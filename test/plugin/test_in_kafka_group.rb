require 'helper'
require 'fluent/test/driver/input'
require 'fluent/test/helpers'
require 'securerandom'
require 'tmpdir'

class KafkaGroupInputTest < Test::Unit::TestCase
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
    consumer_group fluentd
    format text
    refresh_topic_interval 0
    @label @kafka
    topics #{TOPIC_NAME}
  ]

  def create_driver(conf = CONFIG)
    Fluent::Test::Driver::Input.new(Fluent::KafkaGroupInput).configure(conf)
  end


  def test_configure
    d = create_driver
    assert_equal [TOPIC_NAME], d.instance.topics
    assert_equal 'text', d.instance.format
    assert_equal 'localhost:9092', d.instance.brokers
  end

  def test_multi_worker_support
    d = create_driver
    assert_true d.instance.multi_workers_ready?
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

  data(SASL_PARAMS.merge(AWS_MSK_IAM_PARAMS))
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

  def test_process_batch_parses_time_format_as_utc
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format json
      topics #{TOPIC_NAME}
      time_source record
      time_format %Y-%m-%dT%H:%M:%S.%NZ
      utc true
    ])
    message = Struct.new(:value, :key, :offset, :create_time, :headers).new(
      {'time' => '2020-11-11T07:58:58.7291622Z'}.to_json, nil, 0, Time.now, {})
    batch = Struct.new(:topic, :partition, :messages).new(TOPIC_NAME, 0, [message])
    emitted = nil
    stub(d.instance).emit_events { |tag, events| emitted = events }

    with_timezone("JST-9") do
      d.instance.process_batch(batch)
    end

    time, _record = emitted.first
    assert_equal Fluent::EventTime.new(Time.utc(2020, 11, 11, 7, 58, 58).to_i, 729162200), time
  end

  class MessageEncodingTest < self
    FakeMessage = Struct.new(:value, :key, :offset, :create_time, :headers)
    FakeBatch = Struct.new(:topic, :partition, :messages)

    def process(conf, messages, with_record_tag: false)
      d = create_driver(%[
        brokers localhost:9092
        consumer_group fluentd
        topics #{TOPIC_NAME}
        kafka_message_key key
        add_headers true
        #{conf}
      ])
      emitted = []
      stub(d.instance).emit_events { |tag, events| events.each { |_time, record, _msg| emitted << [tag, record] } }
      batch = FakeBatch.new(TOPIC_NAME, 0, messages)
      if with_record_tag
        d.instance.process_batch_with_record_tag(batch)
      else
        d.instance.process_batch(batch)
      end
      emitted
    end

    data("text" => ["text", "あ", "\xFF"],
         "ltsv" => ["ltsv", "message:あ", "message:\xFF"],
         "custom parser" => ["none", "あ", "\xFF"])
    def test_marks_valid_utf8_as_utf8(data)
      format, valid_value, invalid_value = data
      emitted = process("format #{format}",
                        [FakeMessage.new(valid_value.b, 'い'.b, 0, Time.now, {'う'.b => 'え'.b}),
                         FakeMessage.new(invalid_value.b, "\xFF".b, 1, Time.now, {"\xFF".b => "\xFF".b})])

      assert_equal([[TOPIC_NAME, {'message' => 'あ', 'key' => 'い', 'う' => 'え'}],
                    [TOPIC_NAME, {'message' => "\xFF".b, 'key' => "\xFF".b, "\xFF".b => "\xFF".b}]],
                   emitted)
    end

    def test_marks_valid_utf8_key_and_headers_as_utf8_with_record_tag
      emitted = process("format json\ntag_source record",
                        [FakeMessage.new('{"tag":"app"}', 'い'.b, 0, Time.now, {'う'.b => 'え'.b}),
                         FakeMessage.new('{"tag":"app"}', "\xFF".b, 1, Time.now, {"\xFF".b => "\xFF".b})],
                        with_record_tag: true)

      assert_equal([['app', {'tag' => 'app', 'key' => 'い', 'う' => 'え'}],
                    ['app', {'tag' => 'app', 'key' => "\xFF".b, "\xFF".b => "\xFF".b}]],
                   emitted)
    end
  end

  FakeMessage = Struct.new(:value, :key, :offset, :create_time, :headers)
  FakeBatch = Struct.new(:topic, :partition, :messages)

  # The events that process_batch passes to emit_events for these messages with format text, from offset 10
  def text_events(messages)
    messages.each_with_index.map { |message, i|
      [event_time, {'message' => message}, FakeMessage.new(message, nil, 10 + i, Time.now, {}), 0]
    }
  end

  def test_emit_events_with_buffer_chunk_overflow
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise Fluent::Plugin::Buffer::BufferChunkOverflowError, "too large" }
    stub(d.instance).router { router }

    assert_nothing_raised do
      d.instance.emit_events("test", text_events(['record 1']), "topic/0")
    end
    assert_true d.logs.any? { |log| log.include?("Skipped records larger than the buffer chunk limit size") && log.include?("too large") }
  end

  data("format error" => JSON::GeneratorError,
       "nesting error" => JSON::NestingError,
       "ArgumentError" => ArgumentError,
       "TypeError" => TypeError)
  def test_emit_events_skips_records_that_fail_to_emit(error)
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise error, "cannot format" }
    stub(d.instance).router { router }

    assert_nothing_raised do
      d.instance.emit_events("test", text_events(['record 1', 'bad']), "topic/0")
    end
    assert_true d.logs.any? { |log| log.include?("Skipped records that could not be emitted from topic/0") && log.include?("cannot format") }
    assert_false d.logs.any? { |log| log.include?("Skipped a record that could not be emitted") }
  end

  data("Kafka::ConnectionError" => Kafka::ConnectionError,
       "Errno::ENOSPC" => Errno::ENOSPC,
       "RuntimeError" => RuntimeError)
  def test_emit_events_raises_errors_that_may_go_away(error)
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise error, "output is down" }
    stub(d.instance).router { router }

    assert_raise(error) do
      d.instance.emit_events("test", text_events(['record 1']), "topic/0")
    end
  end

  def test_emit_events_raises_when_buffer_stays_full
    d = create_driver(CONFIG + "retry_emit_limit 1\n")
    d.instance.instance_variable_set(:@consumer, Object.new)
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).twice { raise Fluent::KafkaGroupInput::BufferError, "buffer space has too many data" }
    stub(d.instance).router { router }
    stub(d.instance).sleep

    assert_raise_message("Exceeds retry_emit_limit") do
      d.instance.emit_events("test", text_events(['record 1']), "topic/0")
    end
    assert_false d.logs.any? { |log| log.include?("Skipped records that could not be emitted") }
  end

  def test_emit_events_stops_retrying_on_shutdown
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise Fluent::KafkaGroupInput::BufferError, "buffer space has too many data" }
    stub(d.instance).router { router }

    assert_raise(Fluent::KafkaGroupInput::ForShutdown) do
      d.instance.emit_events("test", text_events(['record 1']), "topic/0")
    end
  end

  # Like a buffered output that cannot format a record, writes nothing from a stream with the record "bad"
  class BadRecordRouter
    attr_reader :emitted

    def initialize(&on_emit)
      @emitted = []
      @on_emit = on_emit
    end

    def emit_stream(tag, es)
      records = []
      es.each { |_time, record| records << record['message'] }
      raise JSON::GeneratorError, "cannot format" if records.include?('bad')
      @on_emit.call(records) if @on_emit
      @emitted << [tag, records]
    end
  end

  def test_emit_events_emits_records_one_by_one_to_skip_only_records_that_fail_to_emit
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error true\n")
    router = BadRecordRouter.new
    stub(d.instance).router { router }

    assert_nothing_raised do
      d.instance.emit_events("test", text_events(['record 1', 'bad', 'record 3', 'bad']), "topic/0")
    end
    assert_equal([['test', ['record 1']], ['test', ['record 3']]], router.emitted)
    warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from topic/0") }
    assert_equal(['offset=11', 'offset=13'], warnings.map { |log| log[/offset=\d+/] })
    assert_false d.logs.any? { |log| log.include?("Skipped records that could not be emitted") }
  end

  def test_emit_events_retries_full_buffer_while_emitting_records_one_by_one
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error true\n")
    d.instance.instance_variable_set(:@consumer, Object.new)
    full = true
    router = BadRecordRouter.new { |records|
      if records == ['record 3'] && full
        full = false
        raise Fluent::KafkaGroupInput::BufferError, "buffer space has too many data"
      end
    }
    stub(d.instance).router { router }
    mock(d.instance).sleep(1).once

    d.instance.emit_events("test", text_events(['record 1', 'bad', 'record 3']), "topic/0")
    assert_equal([['test', ['record 1']], ['test', ['record 3']]], router.emitted)
  end

  def test_emit_events_raises_errors_that_may_go_away_while_emitting_records_one_by_one
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error true\n")
    router = BadRecordRouter.new { |records| raise Errno::ENOSPC, "disk is full" if records == ['record 3'] }
    stub(d.instance).router { router }

    assert_raise(Errno::ENOSPC) do
      d.instance.emit_events("test", text_events(['record 1', 'bad', 'record 3']), "topic/0")
    end
  end

  data("by default" => [false, [['record 1', 'bad', 'record 3'], []], [], 1],
       "emit_one_by_one_on_unrecoverable_error" => [true, [['record 1', 'bad', 'record 3', 'record 1', 'bad', 'record 3'], ['record 1', 'record 3']], ['offset=1'], 0])
  def test_process_batch_with_copy_whose_second_store_fails(data)
    emit_one_by_one, expected_written, expected_record_warnings, expected_stream_warnings = data
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error #{emit_one_by_one}\n")
    router, stores = create_copy_router
    stub(d.instance).router { router }
    messages = ['record 1', 'bad', 'record 3'].each_with_index.map { |value, i| FakeMessage.new(value, nil, i, Time.now, {}) }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, messages))

    assert_equal(expected_written, stores.map(&:written))
    record_warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from #{TOPIC_NAME}/0") }
    assert_equal(expected_record_warnings, record_warnings.map { |log| log[/offset=\d+/] })
    assert_equal(expected_stream_warnings, d.logs.count { |log| log.include?("Skipped records that could not be emitted from #{TOPIC_NAME}/0") })
  end

  def test_process_batch_emits_records_built_again_from_messages_one_by_one
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format json
      time_source record
      emit_one_by_one_on_unrecoverable_error true
      topics #{TOPIC_NAME}
    ])
    output = RecordOutput.new
    router = create_parser_filter_router(output)
    stub(d.instance).router { router }
    messages = parser_filter_payloads.each_with_index.map { |payload, i| FakeMessage.new(payload, nil, i, Time.now, {}) }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, messages))

    assert_equal(parsed_records_without_the_3rd, output.written)
    warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from #{TOPIC_NAME}/0") }
    assert_equal(['offset=2'], warnings.map { |log| log[/offset=\d+/] })
  end

  def test_process_batch_retries_full_buffer_with_records_built_again_from_messages
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format json
      time_source record
      topics #{TOPIC_NAME}
    ])
    d.instance.instance_variable_set(:@consumer, Object.new)
    output = OverflowOnceOutput.new
    router = create_parser_filter_router(output)
    stub(d.instance).router { router }
    mock(d.instance).sleep(1).once
    messages = parser_filter_payloads.first(2).each_with_index.map { |payload, i| FakeMessage.new(payload, nil, i, Time.now, {}) }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, messages))

    assert_equal(parsed_records_without_the_3rd.first(2), output.written)
  end

  def test_process_batch_retries_full_buffer_with_the_record_of_the_failed_attempt_when_it_is_not_parsed_again
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format json
      time_source record
      kafka_message_key key
      topics #{TOPIC_NAME}
    ])
    d.instance.instance_variable_set(:@consumer, Object.new)
    fail_second_parse_of_second_message(d.instance)
    output = KeyTakingOverflowOnceOutput.new
    router = Fluent::EventRouter.new(output, Fluent::Engine.root_agent)
    stub(d.instance).router { router }
    mock(d.instance).sleep(1).once
    messages = keyed_payloads.first(2).each_with_index.map { |payload, i| FakeMessage.new(payload, "k#{i + 1}", i, Time.now, {}) }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, messages))

    assert_equal(keyed_records.first(2), output.written)
  end

  # A message with several events. Only the second event fails, so the records are built again by their position.
  def test_process_batch_emits_events_of_one_message_built_again_one_by_one
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format multiline
      format1 /^(?<message>[a-z]+)$/
      emit_one_by_one_on_unrecoverable_error true
      topics #{TOPIC_NAME}
    ])
    router, stores = create_copy_router
    stub(d.instance).router { router }
    messages = ["a\nbad", 'c'].each_with_index.map { |value, i| FakeMessage.new(value, nil, i, Time.now, {}) }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, messages))

    assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
  end

  # The parser raises after the first event of a message. Building the records again keeps the events before the error.
  def test_process_batch_keeps_events_before_parser_error_when_building_records_again
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format multiline
      format1 /^(?<time>\\S+) (?<message>[a-z]+)$/
      time_format %Y-%m-%dT%H:%M:%S%z
      emit_one_by_one_on_unrecoverable_error true
      topics #{TOPIC_NAME}
    ])
    router, stores = create_copy_router
    stub(d.instance).router { router }
    values = ["2020-11-11T07:58:58+0000 a\nnotatime b", '2020-11-11T07:58:58+0000 bad', '2020-11-11T07:58:58+0000 c']
    messages = values.each_with_index.map { |value, i| FakeMessage.new(value, nil, i, Time.now, {}) }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, messages))

    assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
  end

  def test_process_batch_parses_each_message_once_when_building_records_again
    d = create_driver(%[
      brokers localhost:9092
      consumer_group fluentd
      format multiline
      format1 /^(?<message>[a-z]+)$/
      emit_one_by_one_on_unrecoverable_error true
      topics #{TOPIC_NAME}
    ])
    parser = d.instance.instance_variable_get(:@parser_proc)
    calls = 0
    d.instance.instance_variable_set(:@parser_proc, Proc.new { |msg, &block|
      calls += 1
      parser.call(msg, &block)
    })
    router, stores = create_copy_router
    stub(d.instance).router { router }

    d.instance.process_batch(FakeBatch.new(TOPIC_NAME, 0, [FakeMessage.new("a\nbad\nc", nil, 0, Time.now, {})]))

    assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
    assert_equal(2, calls)
  end

  class RecordTimeTest < self
    FakeMessage = Struct.new(:value, :key, :offset, :create_time, :headers)
    FakeBatch = Struct.new(:topic, :partition, :messages)

    class FakeRouter
      attr_reader :emitted

      def initialize
        @emitted = []
      end

      def emit_stream(tag, es)
        es.each { |time, record| @emitted << [tag, time, record] }
      end
    end

    def message(value, offset)
      FakeMessage.new(value, nil, offset, Time.now, {})
    end

    def process(conf, values, with_record_tag: false)
      d = @driver = create_driver(conf)
      router = FakeRouter.new
      stub(d.instance).router { router }
      batch = FakeBatch.new(TOPIC_NAME, 0, values.each_with_index.map { |v, i| message(v, i) })
      if with_record_tag
        d.instance.process_batch_with_record_tag(batch)
      else
        d.instance.process_batch(batch)
      end
      router.emitted
    end

    data("time key removed by the parser" => ["", false, false],
         "keep_time_key" => ["keep_time_key true", true, false],
         "time key removed by the parser, record tag" => ["", false, true],
         "keep_time_key, record tag" => ["keep_time_key true", true, true])
    def test_custom_parser_time(data)
      extra_conf, keeps_time_key, with_record_tag = data
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format regexp
        expression /^(?<time>\\S+ \\S+ \\S+) (?<tag>\\S+) (?<message>.*)$/
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        #{extra_conf}
        #{with_record_tag ? 'tag_source record' : ''}
        topics #{TOPIC_NAME}
      ]
      emitted = process(conf, ['2020-11-11 07:58:58 +0000 app record 1',
                               'not a time app record 2',
                               '2020-11-11 07:59:00 +0000 app record 3'],
                        with_record_tag: with_record_tag)

      assert_equal(['record 1', 'record 3'], emitted.map { |_, _, r| r['message'] })
      assert_equal([with_record_tag ? 'app' : TOPIC_NAME] * 2, emitted.map { |tag, _, _| tag })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58)),
                    Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 59, 0))],
                   emitted.map { |_, t, _| t })
      assert_equal([keeps_time_key, keeps_time_key], emitted.map { |_, _, r| r.has_key?('time') })
    end

    def test_apache2_parser_time
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format apache2
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        topics #{TOPIC_NAME}
      ]
      emitted = process(conf, ['192.168.0.1 - - [28/Feb/2013:12:00:00 +0900] "GET / HTTP/1.1" 200 777 "-" "Opera/12.0"'])

      assert_equal(['/'], emitted.map { |_, _, r| r['path'] })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2013, 2, 28, 3, 0, 0))], emitted.map { |_, t, _| t })
    end

    def test_custom_parser_time_key_other_than_record_time_key
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format regexp
        expression /^(?<ts>\\S+ \\S+ \\S+) (?<message>.*)$/
        time_key ts
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        topics #{TOPIC_NAME}
      ]
      emitted = process(conf, ['2020-11-11 07:58:58 +0000 record 1'])

      assert_equal([{'message' => 'record 1'}], emitted.map { |_, _, r| r })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))], emitted.map { |_, t, _| t })
    end

    def test_custom_parser_keeps_record_time_key
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format none
        message_key time
        time_key time
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        topics #{TOPIC_NAME}
      ]
      emitted = process(conf, ['2020-11-11 07:58:58 +0000', 'bad'])

      assert_equal([{'time' => '2020-11-11 07:58:58 +0000'}], emitted.map { |_, _, r| r })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))], emitted.map { |_, t, _| t })
      assert_true @driver.logs.any? { |log| log.include?("parser error") && log.include?("bad") }
    end

    data("regexp" => [%[
           format regexp
           expression /^(?<tag>app) (?<message>foo.*)$/
         ], ['app foo1', 'bar', 'app foo2'], ['foo1', 'foo2'], [1]],
         "multiline" => [%[
           format multiline
           format_firstline /^app/
           format1 /^(?<tag>app) (?<message>foo.*)$/
         ], ['app foo1', 'bar', 'app foo2'], ['foo1', 'foo2'], [1]],
         "multiline with several events in a message" => [%[
           format multiline
           format1 /^(?<tag>app) (?<message>foo\\d)$/
         ], ["app foo1\napp foo2", "app foo3\nbar"], ['foo1', 'foo2', 'foo3'], [1]],
         "json null" => ["format json", ['{"tag":"app","message":"foo1"}', 'null'], ['foo1'], [1]])
    def test_emits_only_parsed_records(data)
      parser_conf, values, expected, skipped_offsets = data
      [false, true].each do |with_record_tag|
        emitted = process(%[
          brokers localhost:9092
          consumer_group fluentd
          #{parser_conf}
          #{with_record_tag ? 'tag_source record' : ''}
          topics #{TOPIC_NAME}
        ], values, with_record_tag: with_record_tag)

        assert_equal(expected.map { |m| [with_record_tag ? 'app' : TOPIC_NAME, {'tag' => 'app', 'message' => m}] },
                     emitted.map { |tag, _, r| [tag, r] })
        warnings = @driver.logs.select { |log| log.include?("skipped data that was not parsed into a record in #{TOPIC_NAME}/0") }
        assert_equal(skipped_offsets.map { |o| "offset=#{o}" }, warnings.map { |log| log[/offset=\d+/] })
      end
    end

    data("topic tag" => false, "record tag" => true)
    def test_custom_parser_events(with_record_tag)
      emitted = process(%[
        brokers localhost:9092
        consumer_group fluentd
        format fake
        topics #{TOPIC_NAME}
      ], ['return', 'yield and return', 'no event', 'yield and raise', 'yield twice'], with_record_tag: with_record_tag)

      assert_equal(['returned', 'yielded', 'before error', 'first', 'second'], emitted.map { |_, _, r| r['message'] })
      assert_equal(['offset=3'], @driver.logs.select { |log| log.include?('broken message') }.map { |log| log[/offset=\d+/] })
      assert_false @driver.logs.any? { |log| log.include?('skipped data') }
    end

    data("topic tag" => false, "record tag" => true)
    def test_custom_parser_yield_value_and_returned_array(with_record_tag)
      emitted = process(%[
        brokers localhost:9092
        consumer_group fluentd
        format fake
        topics #{TOPIC_NAME}
      ], ['yield twice', 'check yield value', 'return array'], with_record_tag: with_record_tag)

      assert_equal(['first', 'second', 'checked'], emitted.map { |_, _, r| r['message'] })
      assert_false @driver.logs.any? { |log| log.include?('parser error') }
      warnings = @driver.logs.select { |log| log.include?("skipped data that was not parsed into a record in #{TOPIC_NAME}/0") }
      assert_equal(['offset=2'], warnings.map { |log| log[/offset=\d+/] })
    end

    data("topic tag" => false, "record tag" => true)
    def test_copies_key_and_headers_for_each_event(with_record_tag)
      stub(self).message { FakeMessage.new('yield twice', 'key'.b, 0, Time.now, {'header' => 'value'.b}) }
      emitted = process(%[
        brokers localhost:9092
        consumer_group fluentd
        format fake
        kafka_message_key key
        add_headers true
        topics #{TOPIC_NAME}
      ], ['yield twice'], with_record_tag: with_record_tag)

      first, second = emitted.map { |_, _, r| r }
      assert_equal(['key', 'value'] * 2, [first, second].flat_map { |r| r.values_at('key', 'header') })
      assert_not_same(first['key'], second['key'])
      assert_not_same(first['header'], second['header'])
    end

    # Each event has its own time.
    def test_multiline_parser_time
      emitted = process(%[
        brokers localhost:9092
        consumer_group fluentd
        format multiline
        format1 /^(?<time>\\S+) (?<message>foo\\d)$/
        time_source record
        time_format %Y-%m-%dT%H:%M:%S%z
        topics #{TOPIC_NAME}
      ], ["2020-11-11T07:58:58+0000 foo1\n2020-11-11T07:59:00+0000 foo2"])

      assert_equal([[Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58)), {'message' => 'foo1'}],
                    [Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 59, 0)), {'message' => 'foo2'}]],
                   emitted.map { |_, t, r| [t, r] })
    end

    data("topic tag" => false, "record tag" => true)
    def test_missing_time_key_uses_current_time(with_record_tag)
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format json
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        #{with_record_tag ? 'tag_source record' : ''}
        topics #{TOPIC_NAME}
      ]
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      emitted = process(conf, [{'tag' => 'app', 'message' => 'no time'}.to_json,
                               {'tag' => 'app', 'message' => 'with time', 'time' => '2020-11-11 07:58:58 +0000'}.to_json,
                               {'tag' => 'app', 'message' => 'bad time', 'time' => 1605081538}.to_json],
                        with_record_tag: with_record_tag)

      assert_equal(['no time', 'with time'], emitted.map { |_, _, r| r['message'] })
      assert_equal([now, Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))],
                   emitted.map { |_, t, _| t })
    end

    data("topic tag" => false, "record tag" => true)
    def test_time_field_without_time_format(with_record_tag)
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format json
        time_source record
        #{with_record_tag ? 'tag_source record' : ''}
        topics #{TOPIC_NAME}
      ]
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      emitted = process(conf, [{'tag' => 'app', 'message' => 'record 1', 'time' => 1605081538}.to_json,
                               {'tag' => 'app', 'message' => 'record 2', 'time' => 1605081538.5}.to_json,
                               {'tag' => 'app', 'message' => 'record 3'}.to_json,
                               {'tag' => 'app', 'message' => 'record 4', 'time' => '2020-11-11 07:58:58 +0000'}.to_json,
                               {'tag' => 'app', 'message' => 'record 5', 'time' => nil}.to_json],
                        with_record_tag: with_record_tag)

      assert_equal(['record 1', 'record 2', 'record 3'], emitted.map { |_, _, r| r['message'] })
      assert_equal([Fluent::EventTime] * 3, emitted.map { |_, t, _| t.class })
      assert_equal([[1605081538, 0], [1605081538, 500_000_000], [now.sec, now.nsec]],
                   emitted.map { |_, t, _| [t.sec, t.nsec] })
      parser_errors = @driver.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=3', 'offset=4'], parser_errors.map { |log| log[/offset=\d+/] })
    end

    data("time key removed by the parser" => ["", false],
         "keep_time_key" => ["keep_time_key true", true])
    def test_custom_parser_time_without_time_format(data)
      extra_conf, keeps_time_key = data
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format regexp
        expression /^(?<time>\\d+) (?<message>.*)$/
        time_type unixtime
        #{extra_conf}
        time_source record
        topics #{TOPIC_NAME}
      ]
      emitted = process(conf, ['1605081538 record 1'])

      assert_equal(['record 1'], emitted.map { |_, _, r| r['message'] })
      assert_equal([keeps_time_key], emitted.map { |_, _, r| r.has_key?('time') })
      assert_equal([[Fluent::EventTime, 1605081538]], emitted.map { |_, t, _| [t.class, t.sec] })
    end

    # Fluentd parsers yield the current time when they find no time in the message.
    # It must not take the place of a time field that is not a number.
    def test_custom_parser_finding_no_time_skips_time_field_without_time_format
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format csv
        keys time,message
        time_source record
        topics #{TOPIC_NAME}
      ]
      emitted = process(conf, ['1605081538,record 1', 'not-a-time,record 2'])

      assert_equal([], emitted)
      parser_errors = @driver.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=0', 'offset=1'], parser_errors.map { |log| log[/offset=\d+/] })
    end

    def test_custom_parser_finding_no_time_uses_current_time_for_missing_time_field
      conf = %[
        brokers localhost:9092
        consumer_group fluentd
        format none
        time_source record
        topics #{TOPIC_NAME}
      ]
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      emitted = process(conf, ['record 1'])

      assert_equal([{'message' => 'record 1'}], emitted.map { |_, _, r| r })
      assert_equal([[now.sec, now.nsec]], emitted.map { |_, t, _| [t.sec, t.nsec] })
    end
  end

  class RecordTagTest < self
    FakeMessage = Struct.new(:value, :key, :offset, :create_time, :headers)
    FakeBatch = Struct.new(:topic, :partition, :messages)

    class FakeRouter
      attr_reader :emitted

      def initialize
        @emitted = []
      end

      def emit_stream(tag, es)
        records = []
        es.each { |time, record| records << record['message'] }
        @emitted << [tag, records]
      end
    end

    # Like an output that cannot format a record, fails on the tag app.bad
    class FailingRouter < FakeRouter
      def emit_stream(tag, es)
        raise JSON::GeneratorError, "cannot format" if tag == 'app.bad'
        super
      end
    end

    def tagged_message(tag, message, offset)
      FakeMessage.new({'tag' => tag, 'message' => message}.to_json, nil, offset, Time.now, {})
    end

    def process(messages, extra_conf = '')
      d = @driver = create_driver(%[
        brokers localhost:9092
        consumer_group fluentd
        format json
        tag_source record
        topics #{TOPIC_NAME}
        #{extra_conf}
      ])
      router = FakeRouter.new
      stub(d.instance).router { router }
      d.instance.process_batch_with_record_tag(FakeBatch.new(TOPIC_NAME, 0, messages))
      router.emitted
    end

    data("without prefix and suffix" => ['',
                                          [['app.a', ['record 1']],
                                           [nil, ['record 3']],
                                           ['', ['record 4']],
                                           ['app.b', ['record 7']]],
                                          []],
         "with prefix and suffix" => ["add_prefix prefix\nadd_suffix suffix",
                                      [['prefix.app.a.suffix', ['record 1']],
                                       ['prefix..suffix', ['record 4']],
                                       ['prefix.app.b.suffix', ['record 7']]],
                                      ['offset=2']])
    def test_skips_invalid_tag(data)
      extra_conf, expected_emitted, expected_parser_errors = data
      emitted = process([tagged_message('app.a', 'record 1', 0),
                         tagged_message(7, 'record 2', 1),
                         FakeMessage.new({'message' => 'record 3'}.to_json, nil, 2, Time.now, {}),
                         tagged_message('', 'record 4', 3),
                         tagged_message({'name' => 'app'}, 'record 5', 4),
                         FakeMessage.new("{\"tag\":\"app.\xFF\",\"message\":\"record 6\"}".b, nil, 5, Time.now, {}),
                         tagged_message('app.b', 'record 7', 6)],
                        extra_conf)

      assert_equal(expected_emitted, emitted)
      warnings = @driver.logs.select { |log| log.include?("skipped record with invalid tag in #{TOPIC_NAME}/0") }
      assert_equal(['offset=1', 'offset=4', 'offset=5'],
                   warnings.map { |log| log[/offset=\d+/] })
      parser_errors = @driver.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(expected_parser_errors,
                   parser_errors.map { |log| log[/offset=\d+/] })
    end

    def test_skips_tag_that_fails_to_emit_and_emits_other_tags
      d = create_driver(%[
        brokers localhost:9092
        consumer_group fluentd
        format json
        tag_source record
        topics #{TOPIC_NAME}
      ])
      router = FailingRouter.new
      stub(d.instance).router { router }

      assert_nothing_raised {
        d.instance.process_batch_with_record_tag(FakeBatch.new(TOPIC_NAME, 0, [tagged_message('app.a', 'record 1', 0),
                                                                               tagged_message('app.bad', 'record 2', 1),
                                                                               tagged_message('app.b', 'record 3', 2)]))
      }
      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], router.emitted)
      assert_true d.logs.any? { |log| log.include?("Skipped records that could not be emitted") && log.include?("app.bad") }
    end

    def test_emits_records_of_tag_that_fails_to_emit_one_by_one
      d = create_driver(%[
        brokers localhost:9092
        consumer_group fluentd
        format json
        tag_source record
        emit_one_by_one_on_unrecoverable_error true
        topics #{TOPIC_NAME}
      ])
      router = BadRecordRouter.new
      stub(d.instance).router { router }

      d.instance.process_batch_with_record_tag(FakeBatch.new(TOPIC_NAME, 0, [tagged_message('app.a', 'record 1', 0),
                                                                             tagged_message('app.a', 'bad', 1),
                                                                             tagged_message('app.b', 'record 3', 2),
                                                                             tagged_message('app.a', 'record 4', 3)]))
      assert_equal([['app.a', ['record 1']], ['app.a', ['record 4']], ['app.b', ['record 3']]], router.emitted)
      warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from #{TOPIC_NAME}/0") }
      assert_equal(['offset=1'], warnings.map { |log| log[/offset=\d+/] })
    end

    # An empty stream would still go to the output, and a full buffer for its tag
    # would hold back the tags after it.
    def test_does_not_emit_tag_whose_records_are_all_skipped
      emitted = process([FakeMessage.new({'tag' => 'bad', 'message' => 'record 1', 'time' => 'bad'}.to_json, nil, 0, Time.now, {}),
                         FakeMessage.new({'tag' => 'ok', 'message' => 'record 2', 'time' => 2}.to_json, nil, 1, Time.now, {})],
                        "time_source record")

      assert_equal([['ok', ['record 2']]], emitted)
      parser_errors = @driver.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=0'], parser_errors.map { |log| log[/offset=\d+/] })
    end

    # A tag is emitted at the position of its first message, also when that
    # message is skipped, so a full buffer for a later tag does not hold it back.
    def test_emits_tags_in_order_of_their_first_message
      emitted = process([FakeMessage.new({'tag' => 'open', 'message' => 'record 1', 'time' => 'bad'}.to_json, nil, 0, Time.now, {}),
                         FakeMessage.new({'tag' => 'full', 'message' => 'record 2', 'time' => '2023'}.to_json, nil, 1, Time.now, {}),
                         FakeMessage.new({'tag' => 'open', 'message' => 'record 3', 'time' => '2024'}.to_json, nil, 2, Time.now, {})],
                        "time_source record\ntime_format %Y")

      assert_equal([['open', ['record 3']], ['full', ['record 2']]], emitted)
      parser_errors = @driver.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=0'], parser_errors.map { |log| log[/offset=\d+/] })
    end

    # An output may change the tag in place, as HandleTagNameMixin#filter_record does.
    def test_emits_tag_that_can_be_changed_in_place
      d = create_driver(%[
        brokers localhost:9092
        consumer_group fluentd
        format json
        tag_source record
        add_prefix kafka
        topics #{TOPIC_NAME}
      ])
      emitted = []
      router = Object.new
      router.define_singleton_method(:emit_stream) do |tag, _es|
        frozen = tag.frozen?
        tag.sub!(/\Akafka\./, '')
        emitted << [tag, frozen]
      end
      stub(d.instance).router { router }

      assert_nothing_raised {
        d.instance.process_batch_with_record_tag(FakeBatch.new(TOPIC_NAME, 0, [tagged_message('app.a', 'record 1', 0)]))
      }
      assert_equal([['app.a', false]], emitted)
    end

    def test_retry_emits_tag_from_before_the_change
      d = create_driver(%[
        brokers localhost:9092
        consumer_group fluentd
        format json
        tag_source record
        add_prefix kafka
        retry_emit_limit 1
        topics #{TOPIC_NAME}
      ])
      tags = []
      router = Object.new
      router.define_singleton_method(:emit_stream) do |tag, _es|
        tags << tag.dup
        tag = +tag
        tag.sub!(/\Akafka\./, '')
        raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data" if tags.size == 1
      end
      stub(d.instance).router { router }
      stub(d.instance).sleep
      d.instance.instance_variable_set(:@consumer, Object.new)

      d.instance.process_batch_with_record_tag(FakeBatch.new(TOPIC_NAME, 0, [tagged_message('app.a', 'record 1', 0)]))
      assert_equal(['kafka.app.a', 'kafka.app.a'], tags)
    end
  end

  class ConsumeTest < self
    def setup
      @kafka = Kafka.new(["localhost:9092"], client_id: 'kafka')
      @kafka.create_topic(TOPIC_NAME)
      @producer = @kafka.producer
    end

    def teardown
      @kafka.delete_topic(TOPIC_NAME)
      @kafka.close
    end

    def test_consume
      conf = %[
        @type kafka
        brokers localhost:9092
        format text
        @label @kafka
        refresh_topic_interval 0
        topics #{TOPIC_NAME}
      ]
      d = create_driver

      d.run(expect_records: 1, timeout: 10) do
        sleep 0.1
        @producer.produce("Hello, fluent-plugin-kafka!", topic: TOPIC_NAME)
        @producer.deliver_messages
      end
      expected = {'message'  => 'Hello, fluent-plugin-kafka!'}
      assert_equal expected, d.events[0][2]
    end
  end
end
