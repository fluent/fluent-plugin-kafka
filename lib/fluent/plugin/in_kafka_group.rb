require 'fluent/input'
require 'fluent/time'
require 'fluent/plugin/kafka_plugin_util'

class Fluent::KafkaGroupInput < Fluent::Input
  Fluent::Plugin.register_input('kafka_group', self)

  config_param :brokers, :string, :default => 'localhost:9092',
               :desc => "List of broker-host:port, separate with comma, must set."
  config_param :consumer_group, :string,
               :desc => "Consumer group name, must set."
  config_param :topics, :string,
               :desc => "Listening topics(separate with comma',')."
  config_param :client_id, :string, :default => 'kafka'
  config_param :sasl_over_ssl, :bool, :default => true,
               :desc => "Set to false to prevent SSL strict mode when using SASL authentication"
  config_param :format, :string, :default => 'json',
               :desc => "Supported format: (json|text|ltsv|msgpack)"
  config_param :message_key, :string, :default => 'message',
               :desc => "For 'text' format only."
  config_param :add_headers, :bool, :default => false,
               :desc => "Add kafka's message headers to event record"
  config_param :add_prefix, :string, :default => nil,
               :desc => "Tag prefix (Optional)"
  config_param :add_suffix, :string, :default => nil,
               :desc => "Tag suffix (Optional)"
  config_param :retry_emit_limit, :integer, :default => nil,
               :desc => "How long to stop event consuming when BufferQueueLimitError happens. Wait retry_emit_limit x 1s. The default is waiting until BufferQueueLimitError is resolved"
  config_param :emit_one_by_one_on_unrecoverable_error, :bool, :default => false,
               :desc => "Emit the records of an event stream that fails with an unrecoverable error one by one, and skip only the records that fail. Outputs may get some records twice"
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
  config_param :tag_source, :enum, :list => [:topic, :record], :default => :topic,
               :desc => "Source for the fluentd event tag"
  config_param :record_tag_key, :string, :default => 'tag',
               :desc => "Tag field when tag_source is 'record'"
  config_param :kafka_message_key, :string, :default => nil,
               :desc => "Set kafka's message key to this field"
  config_param :connect_timeout, :integer, :default => nil,
               :desc => "[Integer, nil] the timeout setting for connecting to brokers"
  config_param :socket_timeout, :integer, :default => nil,
               :desc => "[Integer, nil] the timeout setting for socket connection"

  config_param :retry_wait_seconds, :integer, :default => 30
  config_param :disable_retry_limit, :bool, :default => false,
               :desc => "If set true, it disables retry_limit and make Fluentd retry indefinitely (default: false)"
  config_param :retry_limit, :integer, :default => 10,
               :desc => "The maximum number of retries for connecting kafka (default: 10)"
  # Kafka consumer options
  config_param :max_bytes, :integer, :default => 1048576,
               :desc => "Maximum number of bytes to fetch."
  config_param :max_wait_time, :integer, :default => nil,
               :desc => "How long to block until the server sends us data."
  config_param :min_bytes, :integer, :default => nil,
               :desc => "Smallest amount of data the server should send us."
  config_param :session_timeout, :integer, :default => nil,
               :desc => "The number of seconds after which, if a client hasn't contacted the Kafka cluster"
  config_param :offset_commit_interval, :integer, :default => nil,
               :desc => "The interval between offset commits, in seconds"
  config_param :offset_commit_threshold, :integer, :default => nil,
               :desc => "The number of messages that can be processed before their offsets are committed"
  config_param :fetcher_max_queue_size, :integer, :default => nil,
               :desc => "The number of fetched messages per partition that are queued in fetcher queue"
  config_param :refresh_topic_interval, :integer, :default => nil,
               :desc => "The interval of refreshing the topic list in seconds. Zero or unset disables this"
  config_param :start_from_beginning, :bool, :default => true,
               :desc => "Whether to start from the beginning of the topic or just subscribe to new messages being produced"

  include Fluent::KafkaPluginUtil::SSLSettings
  include Fluent::KafkaPluginUtil::SaslSettings
  include Fluent::KafkaPluginUtil::AwsIamSettings
  include Fluent::KafkaPluginUtil::MessageEncoding
  include Fluent::KafkaPluginUtil::RecordTime

  class ForShutdown < StandardError
  end

  BufferError = if defined?(Fluent::Plugin::Buffer::BufferOverflowError)
                  Fluent::Plugin::Buffer::BufferOverflowError
                else
                  Fluent::BufferQueueLimitError
                end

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
    @retry_count = 1
  end

  def _config_to_array(config)
    config_array = config.split(',').map {|k| k.strip }
    if config_array.empty?
      raise Fluent::ConfigError, "kafka_group: '#{config}' is a required parameter"
    end
    config_array
  end

  def multi_workers_ready?
    true
  end

  private :_config_to_array

  def configure(conf)
    super

    $log.info "Will watch for topics #{@topics} at brokers " \
              "#{@brokers} and '#{@consumer_group}' group"

    @topics = _config_to_array(@topics)

    if conf['max_wait_ms']
      log.warn "'max_wait_ms' parameter is deprecated. Use second unit 'max_wait_time' instead"
      @max_wait_time = conf['max_wait_ms'].to_i / 1000
    end

    @parser_proc = setup_parser(conf)

    @consumer_opts = {:group_id => @consumer_group}
    @consumer_opts[:session_timeout] = @session_timeout if @session_timeout
    @consumer_opts[:offset_commit_interval] = @offset_commit_interval if @offset_commit_interval
    @consumer_opts[:offset_commit_threshold] = @offset_commit_threshold if @offset_commit_threshold
    @consumer_opts[:fetcher_max_queue_size] = @fetcher_max_queue_size if @fetcher_max_queue_size
    @consumer_opts[:refresh_topic_interval] = @refresh_topic_interval if @refresh_topic_interval

    @fetch_opts = {}
    @fetch_opts[:max_wait_time] = @max_wait_time if @max_wait_time
    @fetch_opts[:min_bytes] = @min_bytes if @min_bytes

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
        Proc.new { |msg, &block| block.call(nil, Oj.load(msg.value)) }
      rescue LoadError
        require 'json'
        Proc.new { |msg, &block| block.call(nil, JSON.parse(msg.value, allow_duplicate_key: true)) }
      end
    when 'ltsv'
      require 'ltsv'
      Proc.new { |msg, &block| block.call(nil, LTSV.parse(as_utf8(msg.value), {:symbolize_keys => false}).first) }
    when 'msgpack'
      require 'msgpack'
      Proc.new { |msg, &block| block.call(nil, MessagePack.unpack(msg.value)) }
    when 'text'
      Proc.new { |msg, &block| block.call(nil, {@message_key => as_utf8(msg.value).dup}) }
    else
      @custom_parser = Fluent::Plugin.new_parser(conf['format'])
      @custom_parser.configure(conf)
      # The inputs use the time of the parser only for `time_source record`. Get nil
      # instead of the current time when the message has no time for the parser, so
      # that the current time does not replace a time field that cannot be used.
      @custom_parser.estimate_current_event = false if @custom_parser.respond_to?(:estimate_current_event=)
      Proc.new { |msg, &block|
        yielded = false
        record = @custom_parser.parse(as_utf8(msg.value).dup) { |time, r|
          yielded = true
          block.call(time, r)
          r
        }
        # Some custom parsers return the record and do not call the block.
        block.call(nil, record.is_a?(Hash) ? record : nil) unless yielded || record.nil?
      }
    end
  end

  def start
    super

    logger = @get_kafka_client_log ? log : nil
    use_aws_msk_iam = @sasl_aws_msk_iam_access_key_id != nil && @sasl_aws_msk_iam_secret_key_id != nil
    if @scram_mechanism != nil && @username != nil && @password != nil
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, connect_timeout: @connect_timeout, socket_timeout: @socket_timeout,
                         **ruby_kafka_ssl_params, sasl_scram_username: @username, sasl_scram_password: @password,
                         sasl_scram_mechanism: @scram_mechanism, sasl_over_ssl: @sasl_over_ssl)
    elsif @username != nil && @password != nil
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, connect_timeout: @connect_timeout, socket_timeout: @socket_timeout,
                         **ruby_kafka_ssl_params, sasl_plain_username: @username, sasl_plain_password: @password,
                         sasl_over_ssl: @sasl_over_ssl)
    elsif use_aws_msk_iam
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, connect_timeout: @connect_timeout, socket_timeout: @socket_timeout,
                         sasl_aws_msk_iam_secret_key_id: @sasl_aws_msk_iam_secret_key_id, sasl_aws_msk_iam_access_key_id: @sasl_aws_msk_iam_access_key_id, sasl_aws_msk_iam_aws_region: @sasl_aws_msk_iam_aws_region,
                         **ruby_kafka_ssl_params)
    else
      @kafka = Kafka.new(seed_brokers: @brokers, client_id: @client_id, logger: logger, connect_timeout: @connect_timeout, socket_timeout: @socket_timeout,
                         **ruby_kafka_ssl_params, sasl_gssapi_principal: @principal, sasl_gssapi_keytab: @keytab)
    end

    @consumer = setup_consumer
    @thread = Thread.new(&method(:run))
  end

  def shutdown
    # This nil assignment should be guarded by mutex in multithread programming manner.
    # But the situation is very low contention, so we don't use mutex for now.
    # If the problem happens, we will add a guard for consumer.
    consumer = @consumer
    @consumer = nil
    consumer.stop

    @thread.join
    @kafka.close
    super
  end

  def setup_consumer
    consumer = @kafka.consumer(**@consumer_opts)
    @topics.each { |topic|
      if m = /^\/(.+)\/$/.match(topic)
        topic_or_regex = Regexp.new(m[1])
        $log.info "Subscribe to topics matching the regex #{topic}"
      else
        topic_or_regex = topic
        $log.info "Subscribe to topic #{topic}"
      end
      consumer.subscribe(topic_or_regex, start_from_beginning: @start_from_beginning, max_bytes_per_partition: @max_bytes)
    }
    consumer
  end

  def reconnect_consumer
    log.warn "Stopping Consumer"
    consumer = @consumer
    @consumer = nil
    if consumer
      consumer.stop
    end
    log.warn "Could not connect to broker. retry_time:#{@retry_count}. Next retry will be in #{@retry_wait_seconds} seconds"
    @retry_count = @retry_count + 1
    sleep @retry_wait_seconds
    @consumer = setup_consumer
    log.warn "Re-starting consumer #{Time.now.to_s}"
    @retry_count = 0
  rescue =>e
    log.error "unexpected error during re-starting consumer object access", :error => e.to_s
    log.error_backtrace
    if @retry_count <= @retry_limit or disable_retry_limit
      reconnect_consumer
    end
  end

  # Yields each event of the messages. The parser Proc yields the time and the record
  # of each event. The custom parser can yield more than one event for a message, or
  # a nil record for text that does not match. The time is nil for the other formats.
  # index is the position of the event in the events of its message.
  def each_event(batch)
    batch.messages.each { |msg|
      begin
        index = -1
        @parser_proc.call(msg) { |time, record|
          index += 1
          if record.nil?
            log.warn "skipped data that was not parsed into a record in #{batch.topic}/#{batch.partition}", :value => msg.value, :offset => msg.offset
            next
          end
          yield msg, time, record, index
        }
      rescue => e
        log.warn "parser error in #{batch.topic}/#{batch.partition}", :error => e.to_s, :value => msg.value, :offset => msg.offset
        log.debug_backtrace
      end
    }
  end

  def process_batch_with_record_tag(batch)
    events = {}
    each_event(batch) { |msg, parsed_time, record, index|
      begin
        tag = record[@record_tag_key]
        unless tag.nil? || (tag.is_a?(String) && tag.valid_encoding?)
          log.warn "skipped record with invalid tag in #{batch.topic}/#{batch.partition}", :key => @record_tag_key, :value => tag, :offset => msg.offset
          next
        end
        tag = @add_prefix + "." + tag if @add_prefix
        tag = tag + "." + @add_suffix if @add_suffix
        events[tag] ||= []
        case @time_source
        when :kafka
          record_time = Fluent::EventTime.from_time(msg.create_time)
        when :now
          record_time = Fluent::Engine.now
        when :record
          record_time = time_from_record(record, parsed_time)
        else
          log.fatal "BUG: invalid time_source: #{@time_source}"
        end
        add_message_fields(record, msg)
        events[tag] << [record_time, record, msg, index]
      rescue => e
        log.warn "parser error in #{batch.topic}/#{batch.partition}", :error => e.to_s, :value => msg.value, :offset => msg.offset
        log.debug_backtrace
      end
    }

    unless events.empty?
      events.each { |tag, tag_events|
        # The list of a tag is created at its first message, so it stays empty when all
        # records of the tag were skipped. Emitting an empty stream could hold back the other tags.
        next if tag_events.empty?
        emit_events(tag, tag_events, "#{batch.topic}/#{batch.partition}")
      }
    end
  end

  def process_batch(batch)
    events = []
    tag = batch.topic
    tag = @add_prefix + "." + tag if @add_prefix
    tag = tag + "." + @add_suffix if @add_suffix

    each_event(batch) { |msg, parsed_time, record, index|
      begin
        case @time_source
        when :kafka
          record_time = Fluent::EventTime.from_time(msg.create_time)
        when :now
          record_time = Fluent::Engine.now
        when :record
          record_time = time_from_record(record, parsed_time)
        else
          log.fatal "BUG: invalid time_source: #{@time_source}"
        end
        add_message_fields(record, msg)
        events << [record_time, record, msg, index]
      rescue => e
        log.warn "parser error in #{batch.topic}/#{batch.partition}", :error => e.to_s, :value => msg.value, :offset => msg.offset
        log.debug_backtrace
      end
    }

    unless events.empty?
      emit_events(tag, events, "#{batch.topic}/#{batch.partition}")
    end
  end

  def add_message_fields(record, msg)
    if @kafka_message_key
      record[@kafka_message_key] = as_utf8(msg.key).dup
    end
    if @add_headers
      msg.headers.each_pair { |k, v|
        record[as_utf8(k)] = as_utf8(v).dup
      }
    end
    record
  end

  def run
    while @consumer
      begin
        @consumer.each_batch(**@fetch_opts) { |batch|
          if @tag_source == :record
            process_batch_with_record_tag(batch)
          else
            process_batch(batch)
          end
        }
      rescue ForShutdown
      rescue => e
        log.error "unexpected error during consuming events from kafka. Re-fetch events.", :error => e.to_s
        log.error_backtrace
        reconnect_consumer
      end
    end
  rescue => e
    log.error "unexpected error during consumer object access", :error => e.to_s
    log.error_backtrace
  end

  # events has [time, record, msg, index] for each event, where msg is the Kafka message that the event was built from,
  # and index is the position of the event in the events of msg.
  def emit_events(tag, events, source)
    retries = 0
    begin
      es = Fluent::MultiEventStream.new
      events.each { |time, record, _msg| es.add(time, record) }
      # Hash keys are frozen copies, and an output may change the tag in place.
      # Copy it on every attempt, so a retry does not get the changed tag.
      router.emit_stream(tag&.dup, es)
    rescue BufferChunkOverflowError => e
      log.warn "Skipped records larger than the buffer chunk limit size", :tag => tag, :error => e.to_s
    rescue BufferError
      raise ForShutdown if @consumer.nil?

      if @retry_emit_limit
        raise RuntimeError, "Exceeds retry_emit_limit" unless retries < @retry_emit_limit
        retries += 1
      end

      sleep 1
      # The failed attempt may have changed the records, so retry with records built again.
      events = rebuild_events(events)
      retry
    rescue *Fluent::KafkaPluginUtil::EmitErrors::UNRECOVERABLE_ERRORS => e
      # Fetching these records again would fail in the same way and block the partition,
      # for example when the output cannot format a record.
      # Other errors, such as an output that is down, may go away. Keep the offset for them.
      if !@emit_one_by_one_on_unrecoverable_error
        log.warn "Skipped records that could not be emitted from #{source}", :tag => tag, :error => e
      elsif events.size > 1
        # One record is enough to fail the whole stream. Emit the records one by one to skip only the ones that fail.
        # Outputs that wrote some of the records before the error, such as a store of out_copy, get them again.
        rebuild_events(events).each { |event| emit_events(tag, [event], source) }
      else
        _time, _record, msg = events.first
        log.warn "Skipped a record that could not be emitted from #{source}", :tag => tag, :offset => msg.offset, :error => e
      end
    end
  end

  # Filters and outputs may change a record in place, even when the emit fails.
  # So build the records again from their Kafka message, as process_batch and process_batch_with_record_tag do.
  def rebuild_events(events)
    records = {}.compare_by_identity
    events.map { |time, record, msg, index|
      rebuilt = (records[msg] ||= rebuild_records(msg))[index]
      # The parser may not build the record again, for example when it times out. Keep the record of the failed attempt then.
      [time, rebuilt.nil? ? record : add_message_fields(rebuilt, msg), msg, index]
    }
  end

  def rebuild_records(msg)
    records = []
    @parser_proc.call(msg) { |_time, record| records << record }
    records
  rescue
    # each_event logged this error and kept the events before it.
    records
  end
end
