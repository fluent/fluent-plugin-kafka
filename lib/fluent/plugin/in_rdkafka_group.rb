require 'fluent/plugin/input'
require 'fluent/time'
require 'fluent/plugin/kafka_plugin_util'

require 'rdkafka'

class Fluent::Plugin::RdKafkaGroupInput < Fluent::Plugin::Input
  Fluent::Plugin.register_input('rdkafka_group', self)

  helpers :thread, :parser, :compat_parameters

  config_param :topics, :string,
               :desc => "Listening topics(separate with comma',')."

  config_param :format, :string, :default => nil,
               :desc => "Supported format: (json|ltsv|msgpack|none). Required unless a <parse> section is given."
  config_param :message_key, :string, :default => 'message',
               :desc => "For 'format none' only."
  config_param :add_headers, :bool, :default => false,
               :desc => "Add kafka's message headers to event record"
  config_param :add_prefix, :string, :default => nil,
               :desc => "Tag prefix (Optional)"
  config_param :add_suffix, :string, :default => nil,
               :desc => "Tag suffix (Optional)"
  config_param :use_record_time, :bool, :default => false,
               :desc => "Replace message timestamp with contents of 'time' field.",
               :deprecated => "Use 'time_source record' instead."
  config_param :time_source, :enum, :list => [:now, :kafka, :record], :default => :now,
               :desc => "Source for message timestamp."
  config_param :record_time_key, :string, :default => 'time',
               :desc => "Time field when time_source is 'record'"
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

  config_param :retry_emit_limit, :integer, :default => nil,
               :desc => "How long to stop event consuming when BufferQueueLimitError happens. Wait retry_emit_limit x 1s. The default is waiting until BufferQueueLimitError is resolved"
  config_param :emit_one_by_one_on_unrecoverable_error, :bool, :default => false,
               :desc => "Emit the records of an event stream that fails with an unrecoverable error one by one, and skip only the records that fail. Outputs may get some records twice"
  config_param :retry_wait_seconds, :integer, :default => 30
  config_param :disable_retry_limit, :bool, :default => false,
               :desc => "If set true, it disables retry_limit and make Fluentd retry indefinitely (default: false)"
  config_param :retry_limit, :integer, :default => 10,
               :desc => "The maximum number of retries for connecting kafka (default: 10)"

  config_param :max_wait_time_ms, :integer, :default => 250,
               :desc => "How long to block polls in milliseconds until the server sends us data."
  config_param :max_batch_size, :integer, :default => 10000,
               :desc => "Maximum number of log lines emitted in a single batch."

  config_param :kafka_configs, :hash, :default => {},
               :desc => "Kafka configuration properties as desribed in https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md"

  config_section :parse do
    config_set_default :@type, 'json'
  end

  include Fluent::KafkaPluginUtil::SSLSettings
  include Fluent::KafkaPluginUtil::SaslSettings
  include Fluent::KafkaPluginUtil::RdkafkaSecuritySettings
  include Fluent::KafkaPluginUtil::MessageEncoding
  include Fluent::KafkaPluginUtil::RecordTime

  class ForShutdown < StandardError
  end

  BufferError = Fluent::Plugin::Buffer::BufferOverflowError
  BufferChunkOverflowError = Fluent::Plugin::Buffer::BufferChunkOverflowError

  # How long shutdown waits for the consumer thread to emit the records that it has
  SHUTDOWN_WAIT_SECONDS = 10
  # How long the consumer thread waits before it retries a full buffer while the outputs flush at shutdown
  SHUTDOWN_RETRY_WAIT_SECONDS = 0.5

  def initialize
    super

    @time_parser = nil
    @retry_count = 1
    # The consumer thread pushes to this queue when shutdown does not have to wait for it any more
    @thread_released = Queue.new
    # start sets a queue that after_shutdown closes, when the outputs have flushed
    @outputs_flushed = nil
    @waiting_for_flush = false
    @retried_after_flush = false
  end

  def _config_to_array(config)
    config_array = config.split(',').map {|k| k.strip }
    if config_array.empty?
      raise Fluent::ConfigError, "kafka_group: '#{config}' is a required parameter"
    end
    config_array
  end
  private :_config_to_array

  def regex_pattern?(topic)
    topic.start_with?('/') && topic.end_with?('/') ? true : false
  end
  private :regex_pattern?

  def _config_regex_pattern(topic)
    # librdkafka recognizes string as regex pattern if the topic name starts with '^'.
    # https://github.com/confluentinc/librdkafka/blob/570c785e9e35812db8f50254bd2f7e0cf47def39/src/rdkafka.h#L4148
    # https://github.com/confluentinc/librdkafka/blob/e1db7eaa517f0a6438bc846a9c49ede73b9ea211/src/rdkafka_topic.c#L2064
    [topic[1..-2].prepend('^')]
  end
  private :_config_regex_pattern

  def multi_workers_ready?
    true
  end

  def configure(conf)
    compat_parameters_convert(conf, :parser)

    super

    log.warn "The in_rdkafka_group consumer was not yet tested under heavy production load. Use it at your own risk!"

    log.info "Will watch for topics #{@topics} at brokers " \
              "#{@kafka_configs["bootstrap.servers"]} and '#{@kafka_configs["group.id"]}' group"

    topics = @topics.strip
    if regex_pattern?(topics)
      @topics = _config_regex_pattern(topics)
    else
      @topics = _config_to_array(topics)
    end

    parser_conf = conf.elements('parse').first
    unless parser_conf
      raise Fluent::ConfigError, "<parse> section or format parameter is required."
    end
    unless parser_conf["@type"]
      raise Fluent::ConfigError, "parse/@type is required."
    end
    @parser_proc = setup_parser(parser_conf)

    @time_source = :record if @use_record_time

    Fluent::Timezone.validate!(@timezone) if @timezone

    if @time_source == :record and @time_format
      @time_parser = Fluent::TimeParser.new(@time_format, !@utc, @timezone)
    end

    @rdkafka_config = build_config
  end

  def setup_parser(parser_conf)
    format = parser_conf["@type"]
    case format
    when 'json'
      begin
        require 'oj'
        Oj.default_options = Fluent::DEFAULT_OJ_OPTIONS
        Proc.new { |msg, &block| block.call(nil, Oj.load(msg.payload)) }
      rescue LoadError
        require 'json'
        Proc.new { |msg, &block| block.call(nil, JSON.parse(msg.payload, allow_duplicate_key: true)) }
      end
    when 'ltsv'
      require 'ltsv'
      Proc.new { |msg, &block| block.call(nil, LTSV.parse(as_utf8(msg.payload), {:symbolize_keys => false}).first) }
    when 'msgpack'
      require 'msgpack'
      Proc.new { |msg, &block| block.call(nil, MessagePack.unpack(msg.payload)) }
    when 'text'
      # Without a third-party text parser, only the deprecated `type text` in <parse> reaches here.
      Proc.new { |msg, &block| block.call(nil, {@message_key => as_utf8(msg.payload).dup}) }
    else
      @custom_parser = parser_create(usage: 'in-rdkafka-plugin', conf: parser_conf)
      # The inputs use the time of the parser only for `time_source record`. Get nil
      # instead of the current time when the message has no time for the parser, so
      # that the current time does not replace a time field that cannot be used.
      @custom_parser.estimate_current_event = false if @custom_parser.respond_to?(:estimate_current_event=)
      Proc.new { |msg, &block|
        yielded = false
        record = @custom_parser.parse(as_utf8(msg.payload).dup) { |time, r|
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

    @outputs_flushed = Queue.new
    @consumer = setup_consumer

    @thread = thread_create(:in_rdkafka_group, &method(:run))
  end

  def shutdown
    # This nil assignment should be guarded by mutex in multithread programming manner.
    # But the situation is very low contention, so we don't use mutex for now.
    # If the problem happens, we will add a guard for consumer.
    consumer = @consumer
    @consumer = nil
    # Let the thread emit the records that it has, so that the outputs flush them when they stop.
    # Their offsets are committed anyway, at the latest when the consumer is closed.
    # The outputs flush only after this method has returned. So it does not wait for a batch
    # that needs that flush to get room in the buffer: that batch is retried while they flush.
    if @thread && !@thread_released.pop(timeout: SHUTDOWN_WAIT_SECONDS)
      log.warn "The consumer thread did not stop in #{SHUTDOWN_WAIT_SECONDS} seconds. Records that it has not emitted yet may be lost"
    end
    # reconnect_consumer may have closed the consumer already
    consumer.close if consumer

    super
  end

  def after_shutdown
    # The outputs have flushed. Let the batch that waits for room be retried while the router is still there.
    @outputs_flushed.close if @outputs_flushed
    if @waiting_for_flush && !@thread.join(SHUTDOWN_WAIT_SECONDS)
      log.warn "The consumer thread did not stop in #{SHUTDOWN_WAIT_SECONDS} seconds after the outputs flushed. Records that it has not emitted yet may be lost"
    end

    super
  end

  def build_config
    config = rdkafka_security_config
    @kafka_configs.each { |k, v|
      config[k.to_sym] = v
    }
    validate_sasl_over_ssl(config)
    config
  end

  def setup_consumer
    consumer = Rdkafka::Config.new(@rdkafka_config).consumer
    consumer.subscribe(*@topics)
    consumer
  end

  def reconnect_consumer
    log.warn "Stopping Consumer"
    consumer = @consumer
    @consumer = nil
    if consumer
      consumer.close
    end
    # Fluentd is stopping. shutdown waits for this thread, and nothing would use another consumer.
    return unless thread_current_running?
    log.warn "Could not connect to broker. retry_time:#{@retry_count}. Next retry will be in #{@retry_wait_seconds} seconds"
    @retry_count = @retry_count + 1
    sleep @retry_wait_seconds
    # stop of Fluentd wakes this sleep up
    return unless thread_current_running?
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

  class Batch
    attr_reader :topic
    attr_reader :messages

    def initialize(topic)
      @topic = topic
      @messages = []
    end
  end

  # Executes the passed codeblock on a batch of messages.
  # It is guaranteed that every message in a given batch belongs to the same topic, because the tagging logic in :run expects that property.
  # The number of maximum messages in a batch is capped by the :max_batch_size configuration value. It ensures that consuming from a single
  # topic for a long time (e.g. with `auto.offset.reset` set to `earliest`) does not lead to memory exhaustion. Also, calling consumer.poll
  # advances thes consumer offset, so in case the process crashes we might lose at most :max_batch_size messages.
  def each_batch(&block)
    batch = nil
    message = nil
    while @consumer
      message = @consumer.poll(@max_wait_time_ms)
      if message
        if not batch
          batch = Batch.new(message.topic)
        elsif batch.topic != message.topic || batch.messages.size >= @max_batch_size
          yield batch
          batch = Batch.new(message.topic)
        end
        batch.messages << message
      else
        yield batch if batch
        batch = nil
      end
    end
    yield batch if batch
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
            log.warn "skipped data that was not parsed into a record in #{msg.topic}/#{msg.partition}", :value => msg.payload, :offset => msg.offset
            next
          end
          yield msg, time, record, index
        }
      rescue => e
        log.warn "parser error in #{msg.topic}/#{msg.partition}", :error => e.to_s, :value => msg.payload, :offset => msg.offset
        log.debug_backtrace
      end
    }
  end

  def run
    while @consumer
      begin
        each_batch { |batch|
          log.debug "A new batch for topic #{batch.topic} with #{batch.messages.size} messages"
          events = {}
          topic_tag = batch.topic
          topic_tag = @add_prefix + "." + topic_tag if @add_prefix
          topic_tag = topic_tag + "." + @add_suffix if @add_suffix

          each_event(batch) { |msg, parsed_time, record, index|
            begin
              if @tag_source == :record
                tag = record.is_a?(Hash) ? record[@record_tag_key] : nil
                # Anyone who can write to the topic chooses this tag, and it may be used in a path
                # such as ${tag}. Allow only what Kafka allows as a topic name.
                unless tag.is_a?(String) && tag.valid_encoding? && tag.match?(/\A[a-zA-Z0-9._-]{1,249}\z/) && tag != '.' && tag != '..'
                  log.warn "skipped record with invalid tag in #{msg.topic}/#{msg.partition}", :key => @record_tag_key, :value => tag, :offset => msg.offset
                  next
                end
                tag = @add_prefix + "." + tag if @add_prefix
                tag = tag + "." + @add_suffix if @add_suffix
              else
                tag = topic_tag
              end
              case @time_source
              when :kafka
                record_time = Fluent::EventTime.from_time(msg.timestamp)
              when :now
                record_time = Fluent::Engine.now
              when :record
                record_time = time_from_record(record, parsed_time)
              else
                log.fatal "BUG: invalid time_source: #{@time_source}"
              end
              add_message_fields(record, msg)
              (events[tag] ||= []) << [record_time, record, msg, index]
            rescue => e
              log.warn "parser error in #{msg.topic}/#{msg.partition}", :error => e.to_s, :value => msg.payload, :offset => msg.offset
              log.debug_backtrace
            end
          }

          events.each { |tag, tag_events|
            emit_events(tag, tag_events, batch.topic)
          }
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
  ensure
    @thread_released << true
  end

  def add_message_fields(record, msg)
    if @kafka_message_key
      record[@kafka_message_key] = as_utf8(msg.key).dup
    end
    if @add_headers
      msg.headers.each_pair { |k, v|
        # rdkafka returns the values of a repeated header as an Array.
        record[as_utf8(k)] = v.is_a?(Array) ? v.map { |e| as_utf8(e).dup } : as_utf8(v).dup
      }
    end
    record
  end

  # events has [time, record, msg, index] for each event, where msg is the Kafka message that the event was built from,
  # and index is the position of the event in the events of msg.
  def emit_events(tag, events, source)
    retries = 0
    begin
      es = Fluent::MultiEventStream.new
      events.each { |time, record, _msg| es.add(time, record) }
      # Hash keys are frozen copies. Some v0.12 style outputs change the tag in place.
      # Copy it on every attempt, so a retry does not get the changed tag.
      router.emit_stream(tag.dup, es)
    rescue BufferChunkOverflowError => e
      log.warn "Skipped records larger than the buffer chunk limit size", :tag => tag, :error => e.to_s
    rescue BufferError
      if @consumer.nil? || stopped?
        # Fluentd is stopping. The outputs flush once the inputs have shut down, and that may make room.
        raise ForShutdown unless wait_for_outputs_flush
        events = rebuild_events(events)
        retry
      end

      if @retry_emit_limit
        raise RuntimeError, "Exceeds retry_emit_limit" unless retries < @retry_emit_limit
        retries += 1
      end

      sleep 1
      # The failed attempt may have changed the records, so retry with records built again.
      events = rebuild_events(events)
      retry
    rescue *Fluent::KafkaPluginUtil::EmitErrors::UNRECOVERABLE_ERRORS => e
      # The offsets are already stored and committed on close, so these records are not fetched again either.
      # Skipping saves closing the consumer and waiting retry_wait_seconds before the next poll.
      # Other errors, such as an output that is down, may go away. Let them restart the consumer for them.
      if !@emit_one_by_one_on_unrecoverable_error
        log.warn "Skipped records that could not be emitted from #{source}", :tag => tag, :error => e
      elsif events.size > 1
        # One record is enough to fail the whole stream. Emit the records one by one to skip only the ones that fail.
        # Outputs that wrote some of the records before the error, such as a store of out_copy, get them again.
        rebuild_events(events).each { |event| emit_events(tag, [event], source) }
      else
        # A batch can hold the messages of several partitions, so name the partition of the record.
        _time, _record, msg = events.first
        log.warn "Skipped a record that could not be emitted from #{msg.topic}/#{msg.partition}", :tag => tag, :offset => msg.offset, :error => e
      end
    end
  end

  # Lets shutdown return, so that the outputs flush, and waits for the next retry of a full buffer.
  # The retries go on while the outputs flush, so that the records are in the buffer before that flush ends.
  # The last one comes when after_shutdown says that the outputs are done.
  # Returns false after that last retry, or when Fluentd has not started this plugin.
  def wait_for_outputs_flush
    return false if @outputs_flushed.nil? || @retried_after_flush

    unless @waiting_for_flush
      @waiting_for_flush = true
      @thread_released << true
    end
    @outputs_flushed.pop(timeout: SHUTDOWN_RETRY_WAIT_SECONDS)
    @retried_after_flush = @outputs_flushed.closed?
    true
  end

  # Filters and outputs may change a record in place, even when the emit fails.
  # So build the records again from their Kafka message, as run does.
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
