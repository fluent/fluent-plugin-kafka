require 'helper'
require 'fluent/test/driver/input'
require 'fluent/test/helpers'
require 'securerandom'
require 'tmpdir'
require 'json'

class KafkaInputTest < Test::Unit::TestCase
  include Fluent::Test::Helpers
  include RubyKafkaSSLParamsTestHelper
  include EmitOneByOneTestHelper

  def setup
    Fluent::Test.setup
  end

  TOPIC_NAME = "kafka-input-#{SecureRandom.uuid}"

  CONFIG = %[
    @type kafka
    brokers localhost:9092
    format text
    @label @kafka
    topics #{TOPIC_NAME}
  ]

  def create_driver(conf = CONFIG)
    Fluent::Test::Driver::Input.new(Fluent::KafkaInput).configure(conf)
  end


  def test_configure
    d = create_driver
    assert_equal TOPIC_NAME, d.instance.topics
    assert_equal 'text', d.instance.format
    assert_equal 'localhost:9092', d.instance.brokers
  end

  def test_multi_worker_support
    d = create_driver
    assert_false d.instance.multi_workers_ready?
  end

  data("localtime" => ["", Time.new(2020, 11, 11, 7, 58, 58, "+09:00")],
       "utc" => ["utc true", Time.utc(2020, 11, 11, 7, 58, 58)],
       "timezone" => ["timezone -05:00", Time.new(2020, 11, 11, 7, 58, 58, "-05:00")],
       "timezone takes precedence over utc" => ["utc true\ntimezone -05:00", Time.new(2020, 11, 11, 7, 58, 58, "-05:00")])
  def test_configure_time_zone_of_time_format(data)
    params, expected = data
    with_timezone("JST-9") do
      d = create_driver(CONFIG + %[
        time_source record
        time_format %Y-%m-%d %H:%M:%S
        #{params}
      ])
      time_parser = d.instance.instance_variable_get(:@time_parser)
      assert_equal Fluent::EventTime.from_time(expected), time_parser.parse('2020-11-11 07:58:58')
    end
  end

  data(SASL_PARAMS)
  def test_start_passes_ssl_params(sasl_params)
    Dir.mktmpdir do |dir|
      ssl_params, expected = ssl_params_with_files(dir)
      d = create_driver(CONFIG + params_to_conf(ssl_params.merge(sasl_params)))
      options = capture_kafka_new_options {
        assert_raise(KafkaNewCalled) {
          d.instance.start
        }
      }

      assert_equal(expected, options.slice(*expected.keys))
    end
  end

  def test_configure_invalid_timezone
    assert_raise(Fluent::ConfigError) {
      create_driver(CONFIG + %[
        time_source record
        time_format %Y-%m-%d %H:%M:%S
        timezone Invalid/Zone
      ])
    }
  end

  class TopicWatcherTest < self
    FakeMessage = Struct.new(:value, :key, :offset, :create_time)

    class FakeRouter
      attr_reader :emitted, :emitted_times

      def initialize
        @emitted = []
        @emitted_times = []
      end

      def emit_stream(tag, es)
        records = []
        es.each { |time, record|
          records << record
          @emitted_times << time
        }
        @emitted << [tag, records]
      end
    end

    class OverflowRouter < FakeRouter
      def initialize(overflow_tag)
        super()
        @overflow_tag = overflow_tag
      end

      def emit_stream(tag, es)
        raise Fluent::KafkaInput::BufferChunkOverflowError, "too large" if tag == @overflow_tag
        super
      end
    end

    # Mimics Fluent::Plugin::RootAgent#handle_emits_error
    class FakeEmitErrorHandler
      attr_writer :error_collector

      def handle_emits_error(tag, es, error)
        raise error unless @error_collector
        @error_collector.emit_stream(tag, es)
      end

      def emit_error_event(tag, time, record, error)
      end
    end

    class FakeOutput
      attr_reader :emitted

      def initialize(fail_tag: nil, fail_message: nil, error: ArgumentError, &on_emit)
        @emitted = []
        @fail_tag = fail_tag
        @fail_message = fail_message
        @error = error
        @on_emit = on_emit
      end

      # Like a buffered output, writes nothing from a stream that fails
      def emit_events(tag, es)
        raise @error, "output failed" if tag == @fail_tag
        records = []
        es.each { |_time, record| records << record['message'] }
        raise @error, "output failed" if @fail_message && records.include?(@fail_message)
        @on_emit.call(records) if @on_emit
        @emitted << [tag, records]
      end
    end

    def create_event_router(pattern, output, error_output: nil)
      handler = FakeEmitErrorHandler.new
      router = Fluent::EventRouter.new(output, handler)
      router.add_rule(pattern, output)
      if error_output
        error_router = Fluent::EventRouter.new(error_output, handler)
        error_router.add_rule('**', error_output)
        handler.error_collector = error_router
      end
      router
    end

    def create_topic_watcher(messages, router, tag_source: :record, add_prefix: nil, add_suffix: nil, time_source: :now, time_parser: nil, parser: nil, kafka_message_key: nil, emit_one_by_one_on_unrecoverable_error: false)
      kafka = Object.new
      kafka.define_singleton_method(:fetch_messages) { |**args| messages }
      parser ||= Proc.new { |msg, te, &block| block.call(nil, JSON.parse(msg.value)) }

      Fluent::KafkaInput::TopicWatcher.new(
        Fluent::KafkaInput::TopicEntry.new(TOPIC_NAME, 0, 0),
        kafka,
        1,
        parser,
        add_prefix,
        add_suffix,
        nil,
        router,
        kafka_message_key,
        time_source,
        'time',
        time_parser,
        tag_source,
        'tag',
        emit_one_by_one_on_unrecoverable_error)
    end

    def tagged_message(tag, message, offset)
      FakeMessage.new({'tag' => tag, 'message' => message}.to_json, nil, offset, Time.now)
    end

    # An output may change the tag in place, as HandleTagNameMixin#filter_record does.
    class InPlaceTagRouter
      attr_reader :emitted

      def initialize
        @emitted = []
      end

      def emit_stream(tag, es)
        frozen = tag.frozen?
        tag.sub!(/\Akafka\./, '')
        @emitted << [tag, frozen]
      end
    end

    data("tag_source record" => [:record, 'app.a'],
         "tag_source topic" => [:topic, TOPIC_NAME])
    def test_consume_emits_tag_that_can_be_changed_in_place(data)
      tag_source, expected_tag = data
      router = InPlaceTagRouter.new
      assert_nothing_raised {
        create_topic_watcher([tagged_message('app.a', 'record 1', 0)], router, tag_source: tag_source, add_prefix: 'kafka').consume
      }

      assert_equal([[expected_tag, false]], router.emitted)
    end

    def test_consume_with_tag_source_record_emits_stream_per_tag
      messages = [
        tagged_message('app.trusted', 'record 1', 0),
        tagged_message('app.trusted', 'record 2', 1),
        tagged_message('attacker.controlled', 'record 3', 2),
      ]
      router = FakeRouter.new
      create_topic_watcher(messages, router).consume

      assert_equal([['app.trusted', ['record 1', 'record 2']],
                    ['attacker.controlled', ['record 3']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
    end

    def test_consume_with_tag_source_record_applies_prefix_and_suffix_per_tag
      messages = [
        tagged_message('app.trusted', 'record 1', 0),
        tagged_message('attacker.controlled', 'record 2', 1),
      ]
      router = FakeRouter.new
      create_topic_watcher(messages, router, add_prefix: 'prefix', add_suffix: 'suffix').consume

      assert_equal(['prefix.app.trusted.suffix', 'prefix.attacker.controlled.suffix'],
                   router.emitted.map(&:first))
    end

    def test_consume_with_tag_source_record_skips_unparsable_message
      messages = [
        tagged_message('app.trusted', 'record 1', 0),
        FakeMessage.new('this is not json', nil, 1, Time.now),
        tagged_message('attacker.controlled', 'record 2', 2),
      ]
      router = FakeRouter.new
      create_topic_watcher(messages, router).consume

      assert_equal([['app.trusted', ['record 1']],
                    ['attacker.controlled', ['record 2']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
    end

    def test_consume_with_tag_source_record_skips_invalid_tag
      messages = [
        tagged_message('app.trusted', 'record 1', 0),
        tagged_message(7, 'record 2', 1),
        FakeMessage.new({'message' => 'record 3'}.to_json, nil, 2, Time.now),
        tagged_message('', 'record 4', 3),
        tagged_message('attacker.controlled', 'record 5', 4),
      ]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router)
      watcher.consume

      assert_equal([['app.trusted', ['record 1']],
                    ['attacker.controlled', ['record 5']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal(5, watcher.instance_variable_get(:@next_offset))
    end

    def invalid_tag_messages
      [
        tagged_message('app.a', 'record 1', 0),
        FakeMessage.new("{\"tag\":\"app.\xFF\",\"message\":\"record 2\"}".b, nil, 1, Time.now),
        tagged_message('app.b', 'record 3', 2),
      ]
    end

    def test_consume_skips_invalid_tag_when_router_cannot_match_it
      output = FakeOutput.new
      router = create_event_router('app.**', output)
      watcher = create_topic_watcher(invalid_tag_messages, router)
      watcher.consume

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], output.emitted)
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_sends_invalid_tag_to_error_label_when_router_cannot_match_it
      output = FakeOutput.new
      error_output = FakeOutput.new
      router = create_event_router('app.**', output, error_output: error_output)
      watcher = create_topic_watcher(invalid_tag_messages, router)
      watcher.consume

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], output.emitted)
      assert_equal(1, error_output.emitted.size)
      assert_equal(['record 2'], error_output.emitted[0][1])
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_delivers_invalid_tag_when_router_matches_it_without_regexp
      output = FakeOutput.new
      router = create_event_router('**', output)
      watcher = create_topic_watcher(invalid_tag_messages, router)
      watcher.consume

      assert_equal(['record 1', 'record 2', 'record 3'], output.emitted.flat_map { |_tag, records| records })
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_skips_invalid_tag_when_output_raises_for_it
      output = FakeOutput.new(fail_tag: "app.\xFF")
      router = create_event_router('**', output)
      watcher = create_topic_watcher(invalid_tag_messages, router)
      watcher.consume

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], output.emitted)
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    def failing_output_messages
      [
        tagged_message('app.a', 'record 1', 0),
        tagged_message('app.bad', 'record 2', 1),
        tagged_message('app.b', 'record 3', 2),
      ]
    end

    data("format error" => JSON::GeneratorError,
         "nesting error" => JSON::NestingError,
         "ArgumentError" => ArgumentError,
         "TypeError" => TypeError)
    def test_consume_skips_records_that_fail_to_emit(error)
      output = FakeOutput.new(fail_tag: 'app.bad', error: error)
      router = create_event_router('**', output)
      watcher = create_topic_watcher(failing_output_messages, router)
      watcher.consume

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], output.emitted)
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    data("buffer is full" => Fluent::Plugin::Buffer::BufferOverflowError,
         "Kafka::ConnectionError" => Kafka::ConnectionError,
         "Errno::ENOSPC" => Errno::ENOSPC,
         "RuntimeError" => RuntimeError)
    def test_consume_keeps_offset_for_errors_that_may_go_away(error)
      output = FakeOutput.new(fail_tag: 'app.bad', error: error)
      router = create_event_router('**', output)
      watcher = create_topic_watcher(failing_output_messages, router)

      assert_raise(error) { watcher.consume }
      assert_equal(0, watcher.instance_variable_get(:@next_offset))
    end

    data("tag_source topic" => [:topic, TOPIC_NAME],
         "tag_source record" => [:record, 'app'])
    def test_consume_emits_records_one_by_one_to_skip_only_records_that_fail_to_emit(data)
      tag_source, tag = data
      output = FakeOutput.new(fail_message: 'bad', error: TypeError)
      router = create_event_router('**', output)
      messages = ['record 1', 'bad', 'record 3', 'bad', 'record 5'].each_with_index.map { |message, i| tagged_message('app', message, i) }
      watcher = create_topic_watcher(messages, router, tag_source: tag_source, emit_one_by_one_on_unrecoverable_error: true)
      watcher.consume

      assert_equal([[tag, ['record 1']], [tag, ['record 3']], [tag, ['record 5']]], output.emitted)
      warnings = $log.out.logs.select { |log| log.include?("Skipped a record that could not be emitted in #{TOPIC_NAME}/0") }
      assert_equal(['offset=1', 'offset=3'], warnings.map { |log| log[/offset=\d+/] })
      assert_equal(5, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_keeps_offset_for_errors_that_may_go_away_while_emitting_records_one_by_one
      output = FakeOutput.new(fail_message: 'bad', error: TypeError) { |records|
        raise Errno::ENOSPC, "disk is full" if records == ['record 3']
      }
      router = create_event_router('**', output)
      messages = ['record 1', 'bad', 'record 3'].each_with_index.map { |message, i| tagged_message('app', message, i) }
      watcher = create_topic_watcher(messages, router, tag_source: :topic, emit_one_by_one_on_unrecoverable_error: true)

      assert_raise(Errno::ENOSPC) { watcher.consume }
      assert_equal(0, watcher.instance_variable_get(:@next_offset))
    end

    data("by default" => [false, [['record 1', 'bad', 'record 3'], []], [], 1],
         "emit_one_by_one_on_unrecoverable_error" => [true, [['record 1', 'bad', 'record 3', 'record 1', 'bad', 'record 3'], ['record 1', 'record 3']], ['offset=1'], 0])
    def test_consume_with_copy_whose_second_store_fails(data)
      emit_one_by_one, expected_written, expected_record_warnings, expected_stream_warnings = data
      router, stores = create_copy_router
      messages = ['record 1', 'bad', 'record 3'].each_with_index.map { |message, i| tagged_message('app', message, i) }
      watcher = create_topic_watcher(messages, router, tag_source: :topic, emit_one_by_one_on_unrecoverable_error: emit_one_by_one)
      watcher.consume

      assert_equal(expected_written, stores.map(&:written))
      record_warnings = $log.out.logs.select { |log| log.include?("Skipped a record that could not be emitted in #{TOPIC_NAME}/0") }
      assert_equal(expected_record_warnings, record_warnings.map { |log| log[/offset=\d+/] })
      assert_equal(expected_stream_warnings, $log.out.logs.count { |log| log.include?("Skipped records that could not be emitted in #{TOPIC_NAME}/0") })
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_emits_records_built_again_from_messages_one_by_one
      output = RecordOutput.new
      router = create_parser_filter_router(output)
      messages = parser_filter_payloads.each_with_index.map { |payload, i| FakeMessage.new(payload, nil, i, Time.now) }
      watcher = create_topic_watcher(messages, router, tag_source: :topic, time_source: :record, emit_one_by_one_on_unrecoverable_error: true)
      watcher.consume

      assert_equal(parsed_records_without_the_3rd, output.written)
      warnings = $log.out.logs.select { |log| log.include?("Skipped a record that could not be emitted in #{TOPIC_NAME}/0") }
      assert_equal(['offset=2'], warnings.map { |log| log[/offset=\d+/] })
      assert_equal(5, watcher.instance_variable_get(:@next_offset))
    end

    # A message with several events. Only the second event fails, so the records are built again by their position.
    def test_consume_emits_events_of_one_message_built_again_one_by_one
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format multiline
        format1 /^(?<message>[a-z]+)$/
        topics #{TOPIC_NAME}
      ]).instance
      router, stores = create_copy_router
      messages = ["a\nbad", 'c'].each_with_index.map { |value, i| FakeMessage.new(value, nil, i, Time.now) }
      create_topic_watcher(messages, router, tag_source: :topic, parser: input.instance_variable_get(:@parser_proc),
                           emit_one_by_one_on_unrecoverable_error: true).consume

      assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
    end

    # The parser raises after the first event of a message. Building the records again keeps the events before the error.
    def test_consume_keeps_events_before_parser_error_when_building_records_again
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format multiline
        format1 /^(?<time>\\S+) (?<message>[a-z]+)$/
        time_format %Y-%m-%dT%H:%M:%S%z
        topics #{TOPIC_NAME}
      ]).instance
      router, stores = create_copy_router
      values = ["2020-11-11T07:58:58+0000 a\nnotatime b", '2020-11-11T07:58:58+0000 bad', '2020-11-11T07:58:58+0000 c']
      messages = values.each_with_index.map { |value, i| FakeMessage.new(value, nil, i, Time.now) }
      watcher = create_topic_watcher(messages, router, tag_source: :topic, parser: input.instance_variable_get(:@parser_proc),
                                     emit_one_by_one_on_unrecoverable_error: true)
      watcher.consume

      assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_parses_each_message_once_when_building_records_again
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format multiline
        format1 /^(?<message>[a-z]+)$/
        topics #{TOPIC_NAME}
      ]).instance
      parser = input.instance_variable_get(:@parser_proc)
      calls = 0
      counting_parser = Proc.new { |msg, te, &block|
        calls += 1
        parser.call(msg, te, &block)
      }
      router, stores = create_copy_router
      messages = [FakeMessage.new("a\nbad\nc", nil, 0, Time.now)]
      create_topic_watcher(messages, router, tag_source: :topic, parser: counting_parser,
                           emit_one_by_one_on_unrecoverable_error: true).consume

      assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
      assert_equal(2, calls)
    end

    def test_consume_advances_offset_when_every_message_is_skipped
      messages = [
        FakeMessage.new('this is not json', nil, 0, Time.now),
        tagged_message(nil, 'record 1', 1),
      ]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router)
      watcher.consume

      assert_equal([], router.emitted)
      assert_equal(2, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_with_tag_source_topic_emits_single_stream
      messages = [
        tagged_message('app.trusted', 'record 1', 0),
        tagged_message('attacker.controlled', 'record 2', 1),
      ]
      router = FakeRouter.new
      create_topic_watcher(messages, router, tag_source: :topic).consume

      assert_equal([[TOPIC_NAME, ['record 1', 'record 2']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
    end

    def test_consume_with_time_source_record_parses_time_format
      messages = [
        FakeMessage.new({'tag' => 'app', 'time' => '2020-11-11 07:58:58 +0000'}.to_json, nil, 0, Time.now),
      ]
      router = FakeRouter.new
      time_parser = Fluent::TimeParser.new('%Y-%m-%d %H:%M:%S %z')
      create_topic_watcher(messages, router, time_source: :record, time_parser: time_parser).consume

      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))], router.emitted_times)
    end

    def test_consume_with_time_source_record_parses_non_string_time
      messages = [
        FakeMessage.new({'tag' => 'app', 'time' => 1605081538}.to_json, nil, 0, Time.now),
      ]
      router = FakeRouter.new
      time_parser = Fluent::TimeParser.new('%s')
      create_topic_watcher(messages, router, time_source: :record, time_parser: time_parser).consume

      assert_equal([Fluent::EventTime.new(1605081538)], router.emitted_times)
    end

    def test_consume_with_time_source_record_uses_current_time_for_missing_time_key
      messages = [
        FakeMessage.new({'tag' => 'app', 'message' => 'record 1'}.to_json, nil, 0, Time.now),
      ]
      router = FakeRouter.new
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      time_parser = Fluent::TimeParser.new('%Y-%m-%d %H:%M:%S %z')
      create_topic_watcher(messages, router, time_source: :record, time_parser: time_parser).consume

      assert_equal([['app', ['record 1']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal([now], router.emitted_times)
    end

    def test_consume_with_time_source_record_skips_time_not_matching_time_format
      messages = [
        FakeMessage.new({'tag' => 'app', 'message' => 'record 1', 'time' => '2020-11-11 07:58:58 +0000'}.to_json, nil, 0, Time.now),
        FakeMessage.new({'tag' => 'app', 'message' => 'record 2', 'time' => 1605081538}.to_json, nil, 1, Time.now),
        FakeMessage.new({'tag' => 'app', 'message' => 'record 3', 'time' => '2020-11-11 07:59:00 +0000'}.to_json, nil, 2, Time.now),
      ]
      router = FakeRouter.new
      time_parser = Fluent::TimeParser.new('%Y-%m-%d %H:%M:%S %z')
      watcher = create_topic_watcher(messages, router, time_source: :record, time_parser: time_parser)
      watcher.consume

      assert_equal([['app', ['record 1', 'record 3']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58)),
                    Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 59, 0))],
                   router.emitted_times)
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    data("tag_source record" => [:record, 'app'],
         "tag_source topic" => [:topic, TOPIC_NAME])
    def test_consume_with_time_source_record_without_time_format(data)
      tag_source, tag = data
      messages = [
        FakeMessage.new({'tag' => 'app', 'message' => 'record 1', 'time' => 1605081538}.to_json, nil, 0, Time.now),
        FakeMessage.new({'tag' => 'app', 'message' => 'record 2', 'time' => 1605081538.5}.to_json, nil, 1, Time.now),
        FakeMessage.new({'tag' => 'app', 'message' => 'record 3'}.to_json, nil, 2, Time.now),
        FakeMessage.new({'tag' => 'app', 'message' => 'record 4', 'time' => '2020-11-11 07:58:58 +0000'}.to_json, nil, 3, Time.now),
        FakeMessage.new({'tag' => 'app', 'message' => 'record 5', 'time' => nil}.to_json, nil, 4, Time.now),
      ]
      router = FakeRouter.new
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      watcher = create_topic_watcher(messages, router, tag_source: tag_source, time_source: :record)
      watcher.consume

      assert_equal([[tag, ['record 1', 'record 2', 'record 3']]],
                   router.emitted.map { |t, records| [t, records.map { |r| r['message'] }] })
      assert_equal([Fluent::EventTime] * 3, router.emitted_times.map(&:class))
      assert_equal([[1605081538, 0], [1605081538, 500_000_000], [now.sec, now.nsec]],
                   router.emitted_times.map { |t| [t.sec, t.nsec] })
      parser_errors = $log.out.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=3', 'offset=4'], parser_errors.map { |log| log[/offset=\d+/] })
      assert_equal(5, watcher.instance_variable_get(:@next_offset))
    end

    data("time key removed by the parser" => ["", false],
         "keep_time_key" => ["keep_time_key true", true])
    def test_consume_with_time_source_record_and_custom_parser_without_time_format(data)
      extra_conf, keeps_time_key = data
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format regexp
        expression /^(?<time>\\d+) (?<message>.*)$/
        time_type unixtime
        #{extra_conf}
        time_source record
        topics #{TOPIC_NAME}
      ]).instance
      messages = [FakeMessage.new('1605081538 record 1', nil, 0, Time.now)]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router, tag_source: :topic, time_source: :record,
                                     time_parser: input.instance_variable_get(:@time_parser),
                                     parser: input.instance_variable_get(:@parser_proc))
      watcher.consume

      assert_equal([[TOPIC_NAME, ['record 1']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal([keeps_time_key], router.emitted[0][1].map { |r| r.has_key?('time') })
      assert_equal([Fluent::EventTime], router.emitted_times.map(&:class))
      assert_equal([1605081538], router.emitted_times.map(&:sec))
    end

    # Fluentd parsers yield the current time when they find no time in the message.
    # It must not take the place of a time field that is not a number.
    def test_consume_with_time_source_record_and_custom_parser_finding_no_time_skips_time_field_without_time_format
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format csv
        keys time,message
        time_source record
        topics #{TOPIC_NAME}
      ]).instance
      messages = [
        FakeMessage.new('1605081538,record 1', nil, 0, Time.now),
        FakeMessage.new('not-a-time,record 2', nil, 1, Time.now),
      ]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router, tag_source: :topic, time_source: :record,
                                     parser: input.instance_variable_get(:@parser_proc))
      watcher.consume

      assert_equal([], router.emitted)
      parser_errors = $log.out.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=0', 'offset=1'], parser_errors.map { |log| log[/offset=\d+/] })
      assert_equal(2, watcher.instance_variable_get(:@next_offset))
    end

    def test_consume_with_time_source_record_and_custom_parser_finding_no_time_uses_current_time_for_missing_time_key
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format none
        time_source record
        topics #{TOPIC_NAME}
      ]).instance
      messages = [FakeMessage.new('record 1', nil, 0, Time.now)]
      router = FakeRouter.new
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      create_topic_watcher(messages, router, tag_source: :topic, time_source: :record,
                           parser: input.instance_variable_get(:@parser_proc)).consume

      assert_equal([[TOPIC_NAME, [{'message' => 'record 1'}]]], router.emitted)
      assert_equal([[now.sec, now.nsec]], router.emitted_times.map { |t| [t.sec, t.nsec] })
    end

    data("time key removed by the parser" => ["", false],
         "keep_time_key" => ["keep_time_key true", true])
    def test_consume_with_time_source_record_and_custom_parser(data)
      extra_conf, keeps_time_key = data
      conf = %[
        @type kafka
        brokers localhost:9092
        format regexp
        expression /^(?<time>\\S+ \\S+ \\S+) (?<message>.*)$/
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        #{extra_conf}
        topics #{TOPIC_NAME}
      ]
      input = create_driver(conf).instance
      messages = [
        FakeMessage.new('2020-11-11 07:58:58 +0000 record 1', nil, 0, Time.now),
        FakeMessage.new('not a time record 2', nil, 1, Time.now),
        FakeMessage.new('2020-11-11 07:59:00 +0000 record 3', nil, 2, Time.now),
      ]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router, tag_source: :topic, time_source: :record,
                                     time_parser: input.instance_variable_get(:@time_parser),
                                     parser: input.instance_variable_get(:@parser_proc))
      watcher.consume

      assert_equal([[TOPIC_NAME, ['record 1', 'record 3']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58)),
                    Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 59, 0))],
                   router.emitted_times)
      assert_equal([keeps_time_key, keeps_time_key],
                   router.emitted[0][1].map { |r| r.has_key?('time') })
      assert_equal(3, watcher.instance_variable_get(:@next_offset))
    end

    data("apache2" => [%[
           format apache2
           time_format %d/%b/%Y:%H:%M:%S %z
         ], '192.168.0.1 - - [28/Feb/2013:12:00:00 +0900] "GET / HTTP/1.1" 200 777 "-" "Opera/12.0"'],
         "regexp with another time_key" => [%[
           format regexp
           expression /^(?<ts>\\S+) (?<message>.*)$/
           time_key ts
           time_format %Y-%m-%dT%H:%M:%S%z
         ], '2013-02-28T12:00:00+0900 hello'])
    def test_consume_with_time_source_record_and_parser_time_key_other_than_record_time_key(data)
      parser_conf, value = data
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        time_source record
        #{parser_conf}
        topics #{TOPIC_NAME}
      ]).instance
      messages = [FakeMessage.new(value, nil, 0, Time.now)]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router, tag_source: :topic, time_source: :record,
                                     time_parser: input.instance_variable_get(:@time_parser),
                                     parser: input.instance_variable_get(:@parser_proc))
      watcher.consume

      assert_equal([Fluent::EventTime.from_time(Time.utc(2013, 2, 28, 3, 0, 0))],
                   router.emitted_times)
    end

    data("regexp" => [%[
           format regexp
           expression /^(?<message>foo.*)$/
         ], ['foo1', 'bar', 'foo2'], ['foo1', 'foo2'], [1]],
         "multiline" => [%[
           format multiline
           format_firstline /^foo/
           format1 /^(?<message>foo.*)$/
         ], ['foo1', 'bar', 'foo2'], ['foo1', 'foo2'], [1]],
         "multiline with several events in a message" => [%[
           format multiline
           format1 /^(?<message>foo\\d)$/
         ], ["foo1\nfoo2", "foo3\nbar"], ['foo1', 'foo2', 'foo3'], [1]],
         "json null" => ["format json", ['{"message":"foo1"}', 'null'], ['foo1'], [1]])
    def test_consume_emits_only_parsed_records(data)
      parser_conf, values, expected, skipped_offsets = data
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        #{parser_conf}
        topics #{TOPIC_NAME}
      ]).instance
      messages = values.each_with_index.map { |v, i| FakeMessage.new(v, nil, i, Time.now) }
      router = FakeRouter.new
      warnings = []
      stub($log).warn { |message, options| warnings << [message, options[:offset]] }
      watcher = create_topic_watcher(messages, router, tag_source: :topic,
                                     parser: input.instance_variable_get(:@parser_proc))
      watcher.consume

      assert_equal([[TOPIC_NAME, expected.map { |m| {'message' => m} }]], router.emitted)
      assert_equal(skipped_offsets.map { |o| ["skipped data that was not parsed into a record in #{TOPIC_NAME}/0", o] }, warnings)
      assert_equal(values.size, watcher.instance_variable_get(:@next_offset))
    end

    def fake_parser
      create_driver(%[
        @type kafka
        brokers localhost:9092
        format fake
        topics #{TOPIC_NAME}
      ]).instance.instance_variable_get(:@parser_proc)
    end

    def test_consume_custom_parser_events
      values = ['return', 'yield and return', 'no event', 'yield and raise', 'yield twice']
      messages = values.each_with_index.map { |v, i| FakeMessage.new(v, nil, i, Time.now) }
      router = FakeRouter.new
      warnings = []
      stub($log).warn { |message, options| warnings << [message, options[:error], options[:offset]] }
      create_topic_watcher(messages, router, tag_source: :topic, parser: fake_parser).consume

      assert_equal([[TOPIC_NAME, ['returned', 'yielded', 'before error', 'first', 'second']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal([["parser error in #{TOPIC_NAME}/0", 'broken message', 3]], warnings)
    end

    def test_consume_custom_parser_yield_value_and_returned_array
      values = ['yield twice', 'check yield value', 'return array']
      messages = values.each_with_index.map { |v, i| FakeMessage.new(v, nil, i, Time.now) }
      router = FakeRouter.new
      warnings = []
      stub($log).warn { |message, options| warnings << [message, options[:offset]] }
      create_topic_watcher(messages, router, tag_source: :topic, parser: fake_parser).consume

      assert_equal([[TOPIC_NAME, ['first', 'second', 'checked']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal([["skipped data that was not parsed into a record in #{TOPIC_NAME}/0", 2]], warnings)
    end

    def test_add_offset_in_record_with_regexp_parser
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format regexp
        expression /^(?<message>hello)$/
        add_offset_in_record true
        topics #{TOPIC_NAME}
      ]).instance
      messages = ['hello', 'not matched'].each_with_index.map { |v, i| FakeMessage.new(v, nil, i + 5, Time.now) }
      router = FakeRouter.new
      warnings = []
      stub($log).warn { |message, options| warnings << [message, options[:offset]] }
      create_topic_watcher(messages, router, tag_source: :topic, parser: input.instance_variable_get(:@parser_proc)).consume

      assert_equal([[TOPIC_NAME, [{'message' => 'hello', 'kafka_topic' => TOPIC_NAME,
                                   'kafka_partition' => 0, 'kafka_offset' => 5}]]], router.emitted)
      assert_equal([["skipped data that was not parsed into a record in #{TOPIC_NAME}/0", 6]], warnings)
    end

    def test_add_offset_in_record_with_returned_and_yielded_records
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format fake
        add_offset_in_record true
        topics #{TOPIC_NAME}
      ]).instance
      messages = ['return', 'yield twice', 'return array'].each_with_index.map { |v, i| FakeMessage.new(v, nil, i, Time.now) }
      router = FakeRouter.new
      warnings = []
      stub($log).warn { |message, options| warnings << [message, options[:offset]] }
      create_topic_watcher(messages, router, tag_source: :topic, parser: input.instance_variable_get(:@parser_proc)).consume

      expected = [['returned', 0], ['first', 1], ['second', 1]].map do |message, offset|
        {'message' => message, 'kafka_topic' => TOPIC_NAME, 'kafka_partition' => 0, 'kafka_offset' => offset}
      end
      assert_equal([[TOPIC_NAME, expected]], router.emitted)
      assert_equal([["skipped data that was not parsed into a record in #{TOPIC_NAME}/0", 2]], warnings)
    end

    data("regexp" => "format regexp\nexpression /^(?<message>.*)$/", "text" => "format text")
    def test_add_offset_in_record_copies_topic_for_each_event(parser_conf)
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        #{parser_conf}
        topics #{TOPIC_NAME}
        add_offset_in_record true
      ]).instance
      messages = ['one', 'two'].each_with_index.map { |v, i| FakeMessage.new(v, nil, i, Time.now) }
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router, tag_source: :topic,
                                     parser: input.instance_variable_get(:@parser_proc))
      watcher.consume

      first, second = router.emitted.first.last.map { |record| record['kafka_topic'] }
      fetch_topic = watcher.instance_variable_get(:@fetch_args)[:topic]
      assert_equal([TOPIC_NAME, TOPIC_NAME], [first, second])
      assert_not_same(first, second)
      assert_not_same(fetch_topic, first)
      assert_not_same(fetch_topic, second)
    end

    def test_add_offset_in_record_is_disabled_by_default_for_custom_parsers
      messages = [FakeMessage.new('return', nil, 9, Time.now)]
      router = FakeRouter.new
      create_topic_watcher(messages, router, tag_source: :topic, parser: fake_parser).consume

      assert_equal([[TOPIC_NAME, [{'message' => 'returned'}]]], router.emitted)
    end

    def test_consume_copies_key_for_each_event
      router = FakeRouter.new
      create_topic_watcher([FakeMessage.new('yield twice', 'key'.b, 0, Time.now)], router,
                           tag_source: :topic, parser: fake_parser, kafka_message_key: 'key').consume

      keys = router.emitted[0][1].map { |r| r['key'] }
      assert_equal(['key', 'key'], keys)
      assert_not_same(keys[0], keys[1])
    end

    # The driver replaces the logger of the plugin, so this test does not use it.
    data("error" => ['error', 0], "info" => ['info', 1])
    def test_log_level_applies_to_skipped_data(data)
      log_level, expected = data
      input = Fluent::KafkaInput.new
      input.configure(config_element('source', '', {
        '@log_level' => log_level,
        'brokers' => 'localhost:9092',
        'format' => 'regexp',
        'expression' => '/^(?<message>foo.*)$/',
        'topics' => TOPIC_NAME,
      }))
      kafka = Object.new
      stub(kafka).fetch_messages { [FakeMessage.new('bar', nil, 5, Time.now)] }
      stub(Kafka).new { kafka }
      input.define_singleton_method(:run) {} # The test calls consume by itself.
      input.start
      input.instance_variable_get(:@topic_watchers)[0].consume

      warnings = $log.out.logs.select { |log| log.include?('skipped data') && log.include?('value="bar" offset=5') }
      assert_equal(expected, warnings.size)
    end

    data("fatal" => ['fatal', 0], "error" => ['error', 1], "info" => ['info', 6])
    def test_log_level_applies_to_topic_watcher(data)
      log_level, expected = data
      input = Fluent::KafkaInput.new
      input.configure(config_element('source', '', {
        '@log_level' => log_level,
        'brokers' => 'localhost:9092',
        'format' => 'json',
        'tag_source' => 'record',
        'time_source' => 'record',
        'topics' => TOPIC_NAME,
      }))
      values = ['not json', '{}', '{"tag":"app","time":"not a number"}', '{"tag":"large"}', '{"tag":"bad"}', '{"tag":"down"}']
      messages = values.each_with_index.map { |value, i| FakeMessage.new(value, nil, i, Time.now) }
      kafka = Object.new
      stub(kafka).fetch_messages { messages }
      stub(Kafka).new { kafka }
      errors = {
        'large' => Fluent::KafkaInput::BufferChunkOverflowError.new('too large'),
        'bad' => TypeError.new('cannot format'),
        'down' => IOError.new('output is down'),
      }
      router = Object.new
      stub(router).emit_stream { |tag, _es| raise errors[tag] }
      stub(input).router { router }
      input.define_singleton_method(:run) {} # The test calls on_timer by itself.
      input.start
      input.instance_variable_get(:@topic_watchers)[0].on_timer

      patterns = [
        /parser error .* offset=0/,
        /skipped record with invalid tag .* offset=1/,
        /parser error .* offset=2/,
        /Skipped records larger than the buffer chunk limit size .* tag="large"/,
        /Skipped records that could not be emitted .* tag="bad"/,
        /\[error\]: output is down/,
      ]
      assert_equal(expected, patterns.count { |pattern| $log.out.logs.any?(pattern) })
    end

    data("text" => ["text", "あ", "\xFF"],
         "ltsv" => ["ltsv", "message:あ", "message:\xFF"],
         "custom parser" => ["none", "あ", "\xFF"])
    def test_consume_marks_valid_utf8_as_utf8(data)
      format, valid_value, invalid_value = data
      input = create_driver(%[
        @type kafka
        brokers localhost:9092
        format #{format}
        topics #{TOPIC_NAME}
      ]).instance
      messages = [
        FakeMessage.new(valid_value.b, 'い'.b, 0, Time.now),
        FakeMessage.new(invalid_value.b, "\xFF".b, 1, Time.now),
      ]
      router = FakeRouter.new
      watcher = create_topic_watcher(messages, router, tag_source: :topic,
                                     parser: input.instance_variable_get(:@parser_proc),
                                     kafka_message_key: 'key')
      watcher.consume

      assert_equal([[TOPIC_NAME, [{'message' => 'あ', 'key' => 'い'},
                                  {'message' => "\xFF".b, 'key' => "\xFF".b}]]],
                   router.emitted)
    end

    def test_consume_skips_buffer_chunk_overflow
      messages = [
        tagged_message('app.large', 'record 1', 0),
        tagged_message('app.small', 'record 2', 1),
      ]
      router = OverflowRouter.new('app.large')
      watcher = create_topic_watcher(messages, router)
      watcher.consume

      assert_equal([['app.small', ['record 2']]],
                   router.emitted.map { |tag, records| [tag, records.map { |r| r['message'] }] })
      assert_equal(2, watcher.instance_variable_get(:@next_offset))
    end
  end

  class ConsumeTest < self
    def setup
      @kafka = Kafka.new(["localhost:9092"], client_id: 'kafka')
      @producer = @kafka.producer
      # Use a new topic for each test, so that a test can read it from offset 0
      # without seeing messages left over from another test.
      @topic = "kafka-input-#{SecureRandom.uuid}"
    end

    def teardown
      @kafka.delete_topic(@topic)
      @kafka.close
    end

    def test_consume
      conf = %[
        @type kafka
        brokers localhost:9092
        format text
        @label @kafka
        topics #{@topic}
      ]
      d = create_driver(conf)

      d.run(expect_records: 1, timeout: 10) do
        @producer.produce("Hello, fluent-plugin-kafka!", topic: @topic)
        @producer.deliver_messages
      end
      expected = {'message'  => 'Hello, fluent-plugin-kafka!'}
      assert_equal expected, d.events[0][2]
    end

    data("time zone in time_format" => ["%Y-%m-%d %H:%M:%S %z", "", "2020-11-11 07:58:58 +0000", Time.utc(2020, 11, 11, 7, 58, 58)],
         "utc" => ["%Y-%m-%d %H:%M:%S", "utc true", "2020-11-11 07:58:58", Time.utc(2020, 11, 11, 7, 58, 58)],
         "timezone" => ["%Y-%m-%d %H:%M:%S", "timezone -05:00", "2020-11-11 07:58:58", Time.new(2020, 11, 11, 7, 58, 58, "-05:00")])
    def test_consume_with_time_source_record_and_time_format(data)
      time_format, params, time, expected = data
      conf = %[
        @type kafka
        brokers localhost:9092
        format json
        time_source record
        time_format #{time_format}
        #{params}
        offset 0
        @label @kafka
        topics #{@topic}
      ]
      with_timezone("JST-9") do
        d = create_driver(conf)

        d.run(expect_records: 1, timeout: 10) do
          @producer.produce({'time' => time}.to_json, topic: @topic)
          @producer.deliver_messages
        end
        assert_equal Fluent::EventTime.from_time(expected), d.events[0][1]
      end
    end
  end
end
