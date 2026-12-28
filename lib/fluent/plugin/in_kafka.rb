require 'fluent/input'
require 'fluent/time'
require 'fluent/plugin/kafka_plugin_util'

class Fluent::KafkaInput < Fluent::Input
  Fluent::Plugin.register_input('kafka', self)

  config_param :format, :string, :default => 'json',
               :desc => "Supported format: (json|text|ltsv|msgpack)"
  config_param :message_key, :string, :default => 'message',
               :desc => "For 'text' format only."
  config_param :host, :string, :default => nil,
               :desc => "Broker host"
  config_param :port, :integer, :default => nil,
               :desc => "Broker port"
  config_param :brokers, :string, :default => 'localhost:9092',
               :desc => "List of broker-host:port, separate with comma, must set."
  config_param :interval, :integer, :default => 1, # seconds
               :desc => "Interval (Unit: seconds)"
  config_param :topics, :string, :default => nil,
               :desc => "Listening topics(separate with comma',')"
  config_param :client_id, :string, :default => 'kafka'
  config_param :sasl_over_ssl, :bool, :default => true,
               :desc => "Set to false to prevent SSL strict mode when using SASL authentication"
  config_param :partition, :integer, :default => 0,
               :desc => "Listening partition"
  config_param :offset, :integer, :default => -1,
               :desc => "Listening start offset"
  config_param :add_prefix, :string, :default => nil,
               :desc => "Tag prefix"
  config_param :add_suffix, :string, :default => nil,
               :desc => "tag suffix"
  config_param :add_offset_in_record, :bool, :default => false
  config_param :tag_source, :enum, :list => [:topic, :record], :default => :topic,
               :desc => "Source for the fluentd event tag"
  config_param :record_tag_key, :string, :default => 'tag',
               :desc => "Tag field when tag_source is 'record'"

  config_param :offset_zookeeper, :string, :default => nil
  config_param :offset_zk_root_node, :string, :default => '/fluent-plugin-kafka'
  config_param :use_record_time, :bool, :default => false,
               :desc => "Replace message timestamp with contents of 'time' field.",
               :deprecated => "Use 'time_source record' instead."
  config_param :time_source, :enum, :list => [:now, :kafka, :record], :default => :now,
               :desc => "Source for message timestamp."
  config_param :record_time_key, :string, :default => 'time',
               :desc => "Time field when time_source is 'record'"
  config_param :get_kafka_client_log, :bool, :default => false
  config_param :time_format, :string, :default => nil,
               :desc => "Time format to be used to parse 'time' field."
  config_param :utc, :bool, :default => false,
               :desc => "Parse 'time' field as UTC when time_format has no time zone."
  config_param :timezone, :string, :default => nil,
               :desc => "Time zone used to parse 'time' field when time_format has no time zone."
  config_param :kafka_message_key, :string, :default => nil,
               :desc => "Set kafka's message key to this field"
  config_param :emit_one_by_one_on_unrecoverable_error, :bool, :default => false,
               :desc => "Emit the records of an event stream that fails with an unrecoverable error one by one, and skip only the records that fail. Outputs may get some records twice"

  # Kafka#fetch_messages options
  config_param :max_bytes, :integer, :default => nil,
               :desc => "Maximum number of bytes to fetch."
  config_param :max_wait_time, :integer, :default => nil,
               :desc => "How long to block until the server sends us data."
  config_param :min_bytes, :integer, :default => nil,
               :desc => "Smallest amount of data the server should send us."

  include Fluent::KafkaPluginUtil::SSLSettings
  include Fluent::KafkaPluginUtil::SaslSettings
  include Fluent::KafkaPluginUtil::MessageEncoding

  BufferChunkOverflowError = if defined?(Fluent::Plugin::Buffer::BufferChunkOverflowError)
                               Fluent::Plugin::Buffer::BufferChunkOverflowError
                             else
                               Fluent::BufferChunkLimitError
                             end

  unless method_defined?(:router)
    define_method("router") { Fluent::Engine }
  end

  def initialize
    super
    require 'kafka'

    @time_parser = nil
    @zookeeper = nil
  end

  def configure(conf)
    super

    @topic_list = []
    if @topics
      @topic_list = @topics.split(',').map { |topic|
        TopicEntry.new(topic.strip, @partition, @offset)
      }
    else
      conf.elements.select { |element| element.name == 'topic' }.each do |element|
        unless element.has_key?('topic')
          raise Fluent::ConfigError, "kafka: 'topic' is a require parameter in 'topic element'."
        end
        partition = element.has_key?('partition') ? element['partition'].to_i : 0
        offset = element.has_key?('offset') ? element['offset'].to_i : -1
        @topic_list.push(TopicEntry.new(element['topic'], partition, offset))
      end
    end

    if @topic_list.empty?
      raise Fluent::ConfigError, "kafka: 'topics' or 'topic element' is a require parameter"
    end

    # For backward compatibility
    @brokers = case
               when @host && @port
                 ["#{@host}:#{@port}"]
               when @host
                 ["#{@host}:9092"]
               when @port
                 ["localhost:#{@port}"]
               else
                 @brokers
               end

    if conf['max_wait_ms']
      log.warn "'max_wait_ms' parameter is deprecated. Use second unit 'max_wait_time' instead"
      @max_wait_time = conf['max_wait_ms'].to_i / 1000
    end

    @max_wait_time = @interval if @max_wait_time.nil?

    require 'zookeeper' if @offset_zookeeper

    @parser_proc = setup_parser(conf)

    @time_source = :record if @use_record_time

    Fluent::Timezone.validate!(@timezone) if @timezone

    if @time_source == :record and @time_format
      if defined?(Fluent::TimeParser)
        @time_parser = Fluent::TimeParser.new(@time_format, !@utc, @timezone)
      else
        @time_parser = Fluent::TextParser::TimeParser.new(@time_format)
      end
    end
  end

  def setup_parser(conf)
    case @format
    when 'json'
      begin
        require 'oj'
        Oj.default_options = Fluent::DEFAULT_OJ_OPTIONS
        Proc.new { |msg, te, &block|
          r = Oj.load(msg.value)
          add_offset_in_hash(r, te, msg.offset) if @add_offset_in_record
          block.call(nil, r)
        }
      rescue LoadError
        require 'json'
        Proc.new { |msg, te, &block|
          r = JSON.parse(msg.value, allow_duplicate_key: true)
          add_offset_in_hash(r, te, msg.offset) if @add_offset_in_record
          block.call(nil, r)
        }
      end
    when 'ltsv'
      require 'ltsv'
      Proc.new { |msg, te, &block|
        r = LTSV.parse(as_utf8(msg.value), {:symbolize_keys => false}).first
        add_offset_in_hash(r, te, msg.offset) if @add_offset_in_record
        block.call(nil, r)
      }
    when 'msgpack'
      require 'msgpack'
      Proc.new { |msg, te, &block|
        r = MessagePack.unpack(msg.value)
        add_offset_in_hash(r, te, msg.offset) if @add_offset_in_record
        block.call(nil, r)
      }
    when 'text'
      Proc.new { |msg, te, &block|
        r = {@message_key => as_utf8(msg.value)}
        add_offset_in_hash(r, te, msg.offset) if @add_offset_in_record
        block.call(nil, r)
      }
    else
      @custom_parser = Fluent::Plugin.new_parser(conf['format'])
      @custom_parser.configure(conf)
      # The inputs use the time of the parser only for `time_source record`. Get nil
      # instead of the current time when the message has no time for the parser, so
      # that the current time does not replace a time field that cannot be used.
      @custom_parser.estimate_current_event = false if @custom_parser.respond_to?(:estimate_current_event=)
      Proc.new { |msg, te, &block|
        yielded = false
        record = @custom_parser.parse(as_utf8(msg.value)) { |time, r|
          yielded = true
          add_offset_in_hash(r, te, msg.offset) if @add_offset_in_record && r.is_a?(Hash)
          block.call(time, r)
          r
        }
        # Some custom parsers return the record and do not call the block.
        unless yielded || record.nil?
          add_offset_in_hash(record, te, msg.offset) if @add_offset_in_record && record.is_a?(Hash)
          block.call(nil, record.is_a?(Hash) ? record : nil)
        end
      }
    end
  end

  def add_offset_in_hash(hash, te, offset)
    hash['kafka_topic'.freeze] = te.topic.dup
    hash['kafka_partition'.freeze] = te.partition
    hash['kafka_offset'.freeze] = offset
  end

  def start
    super

    @loop = Coolio::Loop.new
    opt = {}
    opt[:max_bytes] = @max_bytes if @max_bytes
    opt[:max_wait_time] = @max_wait_time if @max_wait_time
    opt[:min_bytes] = @min_bytes if @min_bytes

    logger = @get_kafka_client_log ? log : nil
    if @scram_mechanism != nil && @username != nil && @password != nil
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, **ruby_kafka_ssl_params,
                         sasl_scram_username: @username, sasl_scram_password: @password,
                         sasl_scram_mechanism: @scram_mechanism, sasl_over_ssl: @sasl_over_ssl)
    elsif @username != nil && @password != nil
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, **ruby_kafka_ssl_params,
                         sasl_plain_username: @username, sasl_plain_password: @password,
                         sasl_over_ssl: @sasl_over_ssl)
    else
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, **ruby_kafka_ssl_params,
                         sasl_gssapi_principal: @principal, sasl_gssapi_keytab: @keytab)
    end

    @zookeeper = Zookeeper.new(@offset_zookeeper) if @offset_zookeeper

    @topic_watchers = @topic_list.map {|topic_entry|
      offset_manager = OffsetManager.new(topic_entry, @zookeeper, @offset_zk_root_node) if @offset_zookeeper
      TopicWatcher.new(
        topic_entry,
        @kafka,
        interval,
        @parser_proc,
        @add_prefix,
        @add_suffix,
        offset_manager,
        router,
        @kafka_message_key,
        @time_source,
        @record_time_key,
        @time_parser,
        @tag_source,
        @record_tag_key,
        @emit_one_by_one_on_unrecoverable_error,
        opt,
        log: log)
    }
    @topic_watchers.each {|tw|
      tw.attach(@loop)
    }
    @thread = Thread.new(&method(:run))
  end

  def shutdown
    @loop.stop
    @zookeeper.close! if @zookeeper
    @thread.join
    @kafka.close
    super
  end

  def run
    @loop.run
  rescue => e
    $log.error "unexpected error", :error => e.to_s
    $log.error_backtrace
  end

  class TopicWatcher < Coolio::TimerWatcher
    include Fluent::KafkaPluginUtil::MessageEncoding
    include Fluent::KafkaPluginUtil::RecordTime

    def initialize(topic_entry, kafka, interval, parser, add_prefix, add_suffix, offset_manager, router, kafka_message_key, time_source, record_time_key, time_parser, tag_source, record_tag_key, emit_one_by_one_on_unrecoverable_error, options={}, log: $log)
      @topic_entry = topic_entry
      @kafka = kafka
      @callback = method(:consume)
      @parser = parser
      @add_prefix = add_prefix
      @add_suffix = add_suffix
      @options = options
      @offset_manager = offset_manager
      @router = router
      @kafka_message_key = kafka_message_key
      @time_source = time_source
      @record_time_key = record_time_key
      @time_parser = time_parser
      @tag_source = tag_source
      @record_tag_key = record_tag_key
      @emit_one_by_one_on_unrecoverable_error = emit_one_by_one_on_unrecoverable_error
      @log = log

      @next_offset = @topic_entry.offset
      if @topic_entry.offset == -1 && offset_manager
        @next_offset = offset_manager.next_offset
      end
      @fetch_args = {
        topic: @topic_entry.topic,
        partition: @topic_entry.partition,
      }.merge(@options)

      super(interval, true)
    end

    def on_timer
      @callback.call
    rescue => e
      # TODO log?
      $log.error e.to_s
      $log.error_backtrace
    end

    def consume
      offset = @next_offset
      @fetch_args[:offset] = offset
      messages = @kafka.fetch_messages(**@fetch_args)

      return if messages.size.zero?

      events = {}
      topic_tag = @topic_entry.topic
      topic_tag = @add_prefix + "." + topic_tag if @add_prefix
      topic_tag = topic_tag + "." + @add_suffix if @add_suffix

      each_event(messages) { |msg, parsed_time, record, index|
        begin
          if @tag_source == :record
            tag = record[@record_tag_key]
            unless tag.is_a?(String) && !tag.empty?
              $log.warn "skipped record with invalid tag in #{@topic_entry.topic}/#{@topic_entry.partition}", :key => @record_tag_key, :value => tag, :offset => msg.offset
              next
            end
            tag = @add_prefix + "." + tag if @add_prefix
            tag = tag + "." + @add_suffix if @add_suffix
          else
            tag = topic_tag
          end
          case @time_source
          when :kafka
            record_time = Fluent::EventTime.from_time(msg.create_time)
          when :now
            record_time = Fluent::Engine.now
          when :record
            record_time = time_from_record(record, parsed_time)
          else
            $log.fatal "BUG: invalid time_source: #{@time_source}"
          end
          add_message_fields(record, msg)
          (events[tag] ||= []) << [record_time, record, msg, index]
        rescue => e
          $log.warn "parser error in #{@topic_entry.topic}/#{@topic_entry.partition}", :error => e.to_s, :value => msg.value, :offset => msg.offset
          $log.debug_backtrace
        end
      }
      offset = messages.last.offset + 1

      events.each { |tag, tag_events|
        emit_events(tag, tag_events)
      }

      if @offset_manager
        @offset_manager.save_offset(offset)
      end
      @next_offset = offset
    end

    private

    # Yields each event of the messages. The parser Proc yields the time and the record
    # of each event. The custom parser can yield more than one event for a message, or
    # a nil record for text that does not match. The time is nil for the other formats.
    # index is the position of the event in the events of its message.
    def each_event(messages)
      messages.each { |msg|
        begin
          index = -1
          @parser.call(msg, @topic_entry) { |time, record|
            index += 1
            if record.nil?
              @log.warn "skipped data that was not parsed into a record in #{@topic_entry.topic}/#{@topic_entry.partition}", :value => msg.value, :offset => msg.offset
              next
            end
            yield msg, time, record, index
          }
        rescue => e
          $log.warn "parser error in #{@topic_entry.topic}/#{@topic_entry.partition}", :error => e.to_s, :value => msg.value, :offset => msg.offset
          $log.debug_backtrace
        end
      }
    end

    def add_message_fields(record, msg)
      if @kafka_message_key
        record[@kafka_message_key] = as_utf8(msg.key).dup
      end
      record
    end

    # events has [time, record, msg, index] for each event, where msg is the Kafka message that the event was built from,
    # and index is the position of the event in the events of msg.
    def emit_events(tag, events)
      es = Fluent::MultiEventStream.new
      events.each { |time, record, _msg| es.add(time, record) }
      # Hash keys are frozen copies, and an output may change the tag in place
      @router.emit_stream(tag.dup, es)
    rescue BufferChunkOverflowError => e
      $log.warn "Skipped records larger than the buffer chunk limit size in #{@topic_entry.topic}/#{@topic_entry.partition}", :tag => tag, :error => e.to_s
    rescue *Fluent::KafkaPluginUtil::EmitErrors::UNRECOVERABLE_ERRORS => e
      # Fetching these records again would fail in the same way and block the partition,
      # for example when the output cannot format a record or the tag has invalid encoding.
      # Other errors, such as a full buffer or an output that is down, may go away. Keep the offset for them.
      if !@emit_one_by_one_on_unrecoverable_error
        $log.warn "Skipped records that could not be emitted in #{@topic_entry.topic}/#{@topic_entry.partition}", :tag => tag, :error => e
      elsif events.size > 1
        # One record is enough to fail the whole stream. Emit the records one by one to skip only the ones that fail.
        # Outputs that wrote some of the records before the error, such as a store of out_copy, get them again.
        records = {}.compare_by_identity
        events.each { |time, _record, msg, index|
          record = add_message_fields((records[msg] ||= rebuild_records(msg))[index], msg)
          emit_events(tag, [[time, record, msg, index]])
        }
      else
        _time, _record, msg = events.first
        $log.warn "Skipped a record that could not be emitted in #{@topic_entry.topic}/#{@topic_entry.partition}", :tag => tag, :offset => msg.offset, :error => e
      end
    end

    # Filters and outputs may change a record in place, even when the emit fails.
    # So build the records again from their Kafka message, as consume does.
    def rebuild_records(msg)
      records = []
      @parser.call(msg, @topic_entry) { |_time, record| records << record }
      records
    rescue
      # each_event logged this error and kept the events before it.
      records
    end
  end

  class TopicEntry
    def initialize(topic, partition, offset)
      @topic = topic
      @partition = partition
      @offset = offset
    end
    attr_reader :topic, :partition, :offset
  end

  class OffsetManager
    def initialize(topic_entry, zookeeper, zk_root_node)
      @zookeeper = zookeeper
      @zk_path = "#{zk_root_node}/#{topic_entry.topic}/#{topic_entry.partition}/next_offset"
      create_node(@zk_path, topic_entry.topic, topic_entry.partition)
    end

    def create_node(zk_path, topic, partition)
      path = ""
      zk_path.split(/(\/[^\/]+)/).reject(&:empty?).each { |dir|
        path = path + dir
        @zookeeper.create(:path => "#{path}")
      }
      $log.trace "use zk offset node : #{path}"
    end

    def next_offset
      @zookeeper.get(:path => @zk_path)[:data].to_i
    end

    def save_offset(offset)
      @zookeeper.set(:path => @zk_path, :data => offset.to_s)
      $log.trace "update zk offset node : #{offset.to_s}"
    end
  end
end
