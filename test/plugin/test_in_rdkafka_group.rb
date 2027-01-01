require 'helper'
require 'fluent/test/driver/input'
require 'fluent/test/helpers'
require 'securerandom'
require 'tmpdir'

class RdkafkaGroupInputTest < Test::Unit::TestCase
  include Fluent::Test::Helpers
  include EmitOneByOneTestHelper

  def have_rdkafka
    begin
      require 'fluent/plugin/in_rdkafka_group'
      true
    rescue LoadError
      false
    end
  end

  def setup
    omit_unless(have_rdkafka, "rdkafka isn't installed")
    Fluent::Test.setup
  end

  TOPIC_NAME = "kafka-input-#{SecureRandom.uuid}"

  CONFIG = %[
    topics #{TOPIC_NAME}
    kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
    <parse>
      @type none
    </parse>
  ]

  def create_driver(conf = CONFIG)
    Fluent::Test::Driver::Input.new(Fluent::Plugin::RdKafkaGroupInput).configure(conf)
  end


  def test_configure
    d = create_driver
    assert_equal [TOPIC_NAME], d.instance.topics
    assert_equal 'localhost:9092', d.instance.kafka_configs['bootstrap.servers']
  end

  data("format text" => ["format text", Fluent::NotFoundPluginError],
       "<parse> with @type text" => ["<parse>\n @type text\n</parse>", Fluent::NotFoundPluginError],
       "no format and no <parse>" => ["", Fluent::ConfigError])
  def test_configure_without_usable_format(data)
    parser_conf, error = data
    assert_raise(error) do
      create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        #{parser_conf}
      ])
    end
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

  def test_configure_invalid_timezone
    assert_raise(Fluent::ConfigError) {
      create_driver(CONFIG + %[
        time_source record
        time_format %Y-%m-%d %H:%M:%S
        timezone Invalid/Zone
      ])
    }
  end

  def test_build_config_without_security_parameters
    d = create_driver
    config = d.instance.build_config

    assert_equal 'localhost:9092', config[:"bootstrap.servers"]
    assert_equal 'test_group', config[:"group.id"]
    assert_equal 'PLAINTEXT', config[:"security.protocol"]
    assert_nil config[:"ssl.endpoint.identification.algorithm"]
    assert_nil config[:"sasl.mechanisms"]
  end

  def test_build_config_ssl_ca_certs_from_system
    d = create_driver(CONFIG + %[
      ssl_ca_certs_from_system true
    ])
    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_equal 'https', config[:"ssl.endpoint.identification.algorithm"]
    assert_equal true, config[:"enable.ssl.certificate.verification"]
    assert_nil config[:"ssl.ca.location"]
  end

  def test_build_config_ssl_client_cert
    d = create_driver(CONFIG + %[
      ssl_ca_cert /path/to/ca_cert.pem
      ssl_client_cert /path/to/cert.pem
      ssl_client_cert_key /path/to/key.pem
      ssl_client_cert_key_password secret
    ])
    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_equal '/path/to/ca_cert.pem', config[:"ssl.ca.location"]
    assert_equal '/path/to/cert.pem', config[:"ssl.certificate.location"]
    assert_equal '/path/to/key.pem', config[:"ssl.key.location"]
    assert_equal 'secret', config[:"ssl.key.password"]
  end

  def test_build_config_ssl_verify_hostname_false
    d = create_driver(CONFIG + %[
      ssl_ca_certs_from_system true
      ssl_verify_hostname false
    ])
    config = d.instance.build_config

    assert_equal 'none', config[:"ssl.endpoint.identification.algorithm"]
    assert_equal true, config[:"enable.ssl.certificate.verification"]
  end

  def test_build_config_sasl_plain_over_ssl
    d = create_driver(CONFIG + %[
      username testuser
      password testpass
      ssl_ca_certs_from_system true
    ])
    config = d.instance.build_config

    assert_equal 'SASL_SSL', config[:"security.protocol"]
    assert_equal 'PLAIN', config[:"sasl.mechanisms"]
    assert_equal 'testuser', config[:"sasl.username"]
    assert_equal 'testpass', config[:"sasl.password"]
  end

  def test_configure_sasl_plain_without_ssl_raises
    assert_raise(Fluent::ConfigError) {
      create_driver(CONFIG + %[
        username testuser
        password testpass
      ])
    }
  end

  def test_build_config_sasl_plain_without_ssl_allowed_by_sasl_over_ssl
    d = create_driver(CONFIG + %[
      username testuser
      password testpass
      sasl_over_ssl false
    ])
    config = d.instance.build_config

    assert_equal 'SASL_PLAINTEXT', config[:"security.protocol"]
    assert_equal 'testpass', config[:"sasl.password"]
  end

  data("sha256" => ["sha256", "SCRAM-SHA-256"],
       "sha512" => ["sha512", "SCRAM-SHA-512"])
  def test_build_config_sasl_scram(data)
    mechanism, expected = data
    d = create_driver(CONFIG + %[
      username testuser
      password testpass
      scram_mechanism #{mechanism}
      ssl_ca_certs_from_system true
    ])
    config = d.instance.build_config

    assert_equal expected, config[:"sasl.mechanisms"]
    assert_equal 'SASL_SSL', config[:"security.protocol"]
  end

  def test_build_config_sasl_scram_without_credentials_warns
    d = create_driver(CONFIG + %[
      scram_mechanism sha256
      ssl_ca_certs_from_system true
    ])
    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_nil config[:"sasl.mechanisms"]
    assert_true d.logs.any? { |log| log.include?("scram_mechanism is ignored") }
  end

  def test_build_config_sasl_gssapi
    d = create_driver(CONFIG + %[
      principal kafka/host@REALM
      keytab /path/to/kafka.keytab
      service_name kafka
      ssl_ca_certs_from_system true
    ])
    config = d.instance.build_config

    assert_equal 'SASL_SSL', config[:"security.protocol"]
    assert_equal 'GSSAPI', config[:"sasl.mechanisms"]
    assert_equal 'kafka/host@REALM', config[:"sasl.kerberos.principal"]
    assert_equal '/path/to/kafka.keytab', config[:"sasl.kerberos.keytab"]
    assert_equal 'kafka', config[:"sasl.kerberos.service.name"]
  end

  def test_build_config_kafka_configs_take_precedence
    conf = %[
      topics #{TOPIC_NAME}
      ssl_ca_certs_from_system true
      kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group", "security.protocol": "SASL_SSL", "ssl.endpoint.identification.algorithm": "none"}
      <parse>
        @type none
      </parse>
    ]
    d = create_driver(conf)
    config = d.instance.build_config

    assert_equal 'SASL_SSL', config[:"security.protocol"]
    assert_equal 'none', config[:"ssl.endpoint.identification.algorithm"]
    assert_nil config["security.protocol"]
  end

  def test_configure_sasl_plaintext_in_kafka_configs_raises
    conf = %[
      topics #{TOPIC_NAME}
      kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group", "security.protocol": "SASL_PLAINTEXT", "sasl.mechanisms": "PLAIN", "sasl.username": "testuser", "sasl.password": "testpass"}
      <parse>
        @type none
      </parse>
    ]

    assert_raise(Fluent::ConfigError) {
      create_driver(conf)
    }
    assert_nothing_raised {
      create_driver(conf + "sasl_over_ssl false\n")
    }
  end

  data("uppercase" => "SASL_PLAINTEXT",
       "lowercase" => "sasl_plaintext")
  def test_configure_sasl_plaintext_in_kafka_configs_raises_regardless_of_case(protocol)
    conf = %[
      topics #{TOPIC_NAME}
      username testuser
      password testpass
      kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group", "security.protocol": "#{protocol}"}
      <parse>
        @type none
      </parse>
    ]

    assert_raise(Fluent::ConfigError) {
      create_driver(conf)
    }
  end

  def test_setup_consumer_uses_build_config
    d = create_driver(CONFIG + %[
      ssl_ca_certs_from_system true
    ])
    consumer = Object.new
    stub(consumer).subscribe
    rdkafka_config = Object.new
    stub(rdkafka_config).consumer { consumer }
    passed = nil
    stub(Rdkafka::Config).new { |config| passed = config; rdkafka_config }

    d.instance.setup_consumer

    assert_equal 'localhost:9092', passed[:"bootstrap.servers"]
    assert_equal 'SSL', passed[:"security.protocol"]
  end

  def fake_message(payload, partition, offset)
    RecordTimeTest::FakeMessage.new("topic", partition, payload, nil, offset, Time.now, {})
  end

  # The events that run passes to emit_events for these messages with <parse> @type none
  def text_events(messages)
    messages.map { |msg| [event_time, {'message' => msg.payload}, msg, 0] }
  end

  def test_emit_events_with_buffer_chunk_overflow
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise Fluent::Plugin::Buffer::BufferChunkOverflowError, "too large" }
    stub(d.instance).router { router }

    assert_nothing_raised do
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10)]), "topic")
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
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10), fake_message('bad', 0, 11)]), "topic")
    end
    assert_true d.logs.any? { |log| log.include?("Skipped records that could not be emitted from topic") && log.include?("cannot format") }
    assert_false d.logs.any? { |log| log.include?("Skipped a record that could not be emitted") }
  end

  data("Errno::ENOSPC" => Errno::ENOSPC,
       "RuntimeError" => RuntimeError)
  def test_emit_events_raises_errors_that_may_go_away(error)
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise error, "output is down" }
    stub(d.instance).router { router }

    assert_raise(error) do
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10)]), "topic")
    end
  end

  def test_emit_events_raises_when_buffer_stays_full
    d = create_driver(CONFIG + "retry_emit_limit 1\n")
    d.instance.instance_variable_set(:@consumer, Object.new)
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).twice { raise Fluent::Plugin::RdKafkaGroupInput::BufferError, "buffer space has too many data" }
    stub(d.instance).router { router }
    stub(d.instance).sleep

    assert_raise_message("Exceeds retry_emit_limit") do
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10)]), "topic")
    end
    assert_false d.logs.any? { |log| log.include?("Skipped records that could not be emitted") }
  end

  def test_emit_events_stops_retrying_on_shutdown
    d = create_driver
    router = Object.new
    mock(router).emit_stream("test", is_a(Fluent::MultiEventStream)).once { raise Fluent::Plugin::RdKafkaGroupInput::BufferError, "buffer space has too many data" }
    stub(d.instance).router { router }

    assert_raise(Fluent::Plugin::RdKafkaGroupInput::ForShutdown) do
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10)]), "topic")
    end
  end

  # Like a buffered output that cannot format a record, writes nothing from a stream with the record "bad"
  class BadRecordRouter
    attr_reader :emitted, :tags

    def initialize(&on_emit)
      @emitted = []
      @tags = []
      @on_emit = on_emit
    end

    def emit_stream(tag, es)
      @tags << tag.dup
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
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10), fake_message('bad', 1, 20),
                                                  fake_message('record 3', 0, 11), fake_message('bad', 1, 21)]), "topic")
    end
    assert_equal([['test', ['record 1']], ['test', ['record 3']]], router.emitted)
    warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from topic/1") }
    assert_equal(['offset=20', 'offset=21'], warnings.map { |log| log[/offset=\d+/] })
    assert_false d.logs.any? { |log| log.include?("Skipped records that could not be emitted") }
  end

  def test_emit_events_retries_full_buffer_while_emitting_records_one_by_one
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error true\n")
    d.instance.instance_variable_set(:@consumer, Object.new)
    full = true
    router = BadRecordRouter.new { |records|
      if records == ['record 3'] && full
        full = false
        raise Fluent::Plugin::RdKafkaGroupInput::BufferError, "buffer space has too many data"
      end
    }
    stub(d.instance).router { router }
    mock(d.instance).sleep(1).once

    d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10), fake_message('bad', 0, 11), fake_message('record 3', 0, 12)]), "topic")
    assert_equal([['test', ['record 1']], ['test', ['record 3']]], router.emitted)
  end

  def test_emit_events_raises_errors_that_may_go_away_while_emitting_records_one_by_one
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error true\n")
    router = BadRecordRouter.new { |records| raise Errno::ENOSPC, "disk is full" if records == ['record 3'] }
    stub(d.instance).router { router }

    assert_raise(Errno::ENOSPC) do
      d.instance.emit_events("test", text_events([fake_message('record 1', 0, 10), fake_message('bad', 0, 11), fake_message('record 3', 0, 12)]), "topic")
    end
  end

  # Some v0.12 style outputs change the tag in place, even when they fail
  class InPlaceTagBadRecordRouter < BadRecordRouter
    def emit_stream(tag, es)
      super
    ensure
      tag.sub!(/\Akafka\./, '')
    end
  end

  def test_emit_events_emits_records_one_by_one_with_tag_from_before_the_change
    d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error true\n")
    router = InPlaceTagBadRecordRouter.new
    stub(d.instance).router { router }

    d.instance.emit_events('kafka.test'.freeze, text_events([fake_message('record 1', 0, 10), fake_message('bad', 0, 11)]), "topic")
    assert_equal(['kafka.test'] * 3, router.tags)
    assert_equal([['record 1']], router.emitted.map { |_tag, records| records })
  end

  class RecordTimeTest < self
    FakeMessage = Struct.new(:topic, :partition, :payload, :key, :offset, :timestamp, :headers)

    class FakeRouter
      attr_reader :emitted

      def initialize
        @emitted = []
      end

      def emit_stream(tag, es)
        es.each { |time, record| @emitted << [tag, time, record] }
      end
    end

    # Feeds the messages to run, then stops it the way shutdown does.
    class FakeConsumer
      def initialize(plugin, messages)
        @plugin = plugin
        @messages = messages
      end

      def poll(_timeout)
        message = @messages.shift
        @plugin.instance_variable_set(:@consumer, nil) unless message
        message
      end
    end

    def consume(conf, payloads, key: nil, headers: {})
      d = @driver = create_driver(conf)
      router = FakeRouter.new
      stub(d.instance).router { router }
      messages = payloads.each_with_index.map { |p, i| FakeMessage.new(TOPIC_NAME, 0, p, key, i, Time.now, headers) }
      d.instance.instance_variable_set(:@consumer, FakeConsumer.new(d.instance, messages))
      d.instance.run
      router.emitted
    end

    data("time key removed by the parser" => ["", false],
         "keep_time_key" => ["keep_time_key true", true])
    def test_custom_parser_time(data)
      extra_conf, keeps_time_key = data
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        <parse>
          @type regexp
          expression /^(?<time>\\S+ \\S+ \\S+) (?<message>.*)$/
          time_format %Y-%m-%d %H:%M:%S %z
          #{extra_conf}
        </parse>
      ]
      emitted = consume(conf, ['2020-11-11 07:58:58 +0000 record 1',
                               'not a time record 2',
                               '2020-11-11 07:59:00 +0000 record 3'])

      assert_equal(['record 1', 'record 3'], emitted.map { |_, _, r| r['message'] })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58)),
                    Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 59, 0))],
                   emitted.map { |_, t, _| t })
      assert_equal([keeps_time_key, keeps_time_key], emitted.map { |_, _, r| r.has_key?('time') })
    end

    def test_apache2_parser_time
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        <parse>
          @type apache2
        </parse>
      ]
      emitted = consume(conf, ['192.168.0.1 - - [28/Feb/2013:12:00:00 +0900] "GET / HTTP/1.1" 200 777 "-" "Opera/12.0"'])

      assert_equal(['/'], emitted.map { |_, _, r| r['path'] })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2013, 2, 28, 3, 0, 0))], emitted.map { |_, t, _| t })
    end

    def test_custom_parser_time_key_other_than_record_time_key
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        <parse>
          @type regexp
          expression /^(?<ts>\\S+ \\S+ \\S+) (?<message>.*)$/
          time_key ts
          time_format %Y-%m-%d %H:%M:%S %z
        </parse>
      ]
      emitted = consume(conf, ['2020-11-11 07:58:58 +0000 record 1'])

      assert_equal([{'message' => 'record 1'}], emitted.map { |_, _, r| r })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))], emitted.map { |_, t, _| t })
    end

    def test_custom_parser_keeps_record_time_key
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        <parse>
          @type none
          message_key time
          time_key time
        </parse>
      ]
      emitted = consume(conf, ['2020-11-11 07:58:58 +0000', 'bad'])

      assert_equal([{'time' => '2020-11-11 07:58:58 +0000'}], emitted.map { |_, _, r| r })
      assert_equal([Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))], emitted.map { |_, t, _| t })
      assert_true @driver.logs.any? { |log| log.include?("parser error") && log.include?("bad") }
    end

    data("regexp" => [%[
           @type regexp
           expression /^(?<message>foo.*)$/
         ], ['foo1', 'bar', 'foo2'], ['foo1', 'foo2'], [1]],
         "multiline" => [%[
           @type multiline
           format_firstline /^foo/
           format1 /^(?<message>foo.*)$/
         ], ['foo1', 'bar', 'foo2'], ['foo1', 'foo2'], [1]],
         "multiline with several events in a message" => [%[
           @type multiline
           format1 /^(?<message>foo\\d)$/
         ], ["foo1\nfoo2", "foo3\nbar"], ['foo1', 'foo2', 'foo3'], [1]],
         "json null" => ["@type json", ['{"message":"foo1"}', 'null'], ['foo1'], [1]])
    def test_emits_only_parsed_records(data)
      parser_conf, payloads, expected, skipped_offsets = data
      emitted = consume(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        <parse>
          #{parser_conf}
        </parse>
      ], payloads)

      assert_equal(expected.map { |m| [TOPIC_NAME, {'message' => m}] }, emitted.map { |tag, _, r| [tag, r] })
      warnings = @driver.logs.select { |log| log.include?("skipped data that was not parsed into a record in #{TOPIC_NAME}/0") }
      assert_equal(skipped_offsets.map { |o| "offset=#{o}" }, warnings.map { |log| log[/offset=\d+/] })
    end

    def test_custom_parser_events
      emitted = consume(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        <parse>
          @type fake
        </parse>
      ], ['return', 'yield and return', 'no event', 'yield and raise', 'yield twice'])

      assert_equal(['returned', 'yielded', 'before error', 'first', 'second'], emitted.map { |_, _, r| r['message'] })
      assert_equal(['offset=3'], @driver.logs.select { |log| log.include?('broken message') }.map { |log| log[/offset=\d+/] })
      assert_false @driver.logs.any? { |log| log.include?('skipped data') }
    end

    def test_custom_parser_yield_value_and_returned_array
      emitted = consume(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        <parse>
          @type fake
        </parse>
      ], ['yield twice', 'check yield value', 'return array'])

      assert_equal(['first', 'second', 'checked'], emitted.map { |_, _, r| r['message'] })
      assert_false @driver.logs.any? { |log| log.include?('parser error') }
      warnings = @driver.logs.select { |log| log.include?("skipped data that was not parsed into a record in #{TOPIC_NAME}/0") }
      assert_equal(['offset=2'], warnings.map { |log| log[/offset=\d+/] })
    end

    def test_copies_key_and_headers_for_each_event
      emitted = consume(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        kafka_message_key key
        add_headers true
        <parse>
          @type fake
        </parse>
      ], ['yield twice'], key: 'key'.b, headers: {'header' => 'value'.b, 'repeated' => ['a'.b]})

      first, second = emitted.map { |_, _, r| r }
      assert_equal(['key', 'value', ['a']] * 2, [first, second].flat_map { |r| r.values_at('key', 'header', 'repeated') })
      assert_not_same(first['key'], second['key'])
      assert_not_same(first['header'], second['header'])
      assert_not_same(first['repeated'][0], second['repeated'][0])
    end

    def test_missing_time_key_uses_current_time
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        time_format %Y-%m-%d %H:%M:%S %z
        <parse>
          @type json
        </parse>
      ]
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      emitted = consume(conf, [{'message' => 'no time'}.to_json,
                               {'message' => 'with time', 'time' => '2020-11-11 07:58:58 +0000'}.to_json,
                               {'message' => 'bad time', 'time' => 1605081538}.to_json])

      assert_equal(['no time', 'with time'], emitted.map { |_, _, r| r['message'] })
      assert_equal([now, Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58))],
                   emitted.map { |_, t, _| t })
    end

    data("topic tag" => "topic", "record tag" => "record")
    def test_time_field_without_time_format(tag_source)
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        tag_source #{tag_source}
        <parse>
          @type json
        </parse>
      ]
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      emitted = consume(conf, [{'tag' => 'app', 'message' => 'record 1', 'time' => 1605081538}.to_json,
                               {'tag' => 'app', 'message' => 'record 2', 'time' => 1605081538.5}.to_json,
                               {'tag' => 'app', 'message' => 'record 3'}.to_json,
                               {'tag' => 'app', 'message' => 'record 4', 'time' => '2020-11-11 07:58:58 +0000'}.to_json,
                               {'tag' => 'app', 'message' => 'record 5', 'time' => nil}.to_json])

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
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        <parse>
          @type regexp
          expression /^(?<time>\\d+) (?<message>.*)$/
          time_type unixtime
          #{extra_conf}
        </parse>
      ]
      emitted = consume(conf, ['1605081538 record 1'])

      assert_equal(['record 1'], emitted.map { |_, _, r| r['message'] })
      assert_equal([keeps_time_key], emitted.map { |_, _, r| r.has_key?('time') })
      assert_equal([[Fluent::EventTime, 1605081538]], emitted.map { |_, t, _| [t.class, t.sec] })
    end

    # Fluentd parsers yield the current time when they find no time in the message.
    # It must not take the place of a time field that is not a number.
    def test_custom_parser_finding_no_time_skips_time_field_without_time_format
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        <parse>
          @type csv
          keys time,message
        </parse>
      ]
      emitted = consume(conf, ['1605081538,record 1', 'not-a-time,record 2'])

      assert_equal([], emitted)
      parser_errors = @driver.logs.select { |log| log.include?("parser error in #{TOPIC_NAME}/0") }
      assert_equal(['offset=0', 'offset=1'], parser_errors.map { |log| log[/offset=\d+/] })
    end

    def test_custom_parser_finding_no_time_uses_current_time_for_missing_time_field
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        <parse>
          @type none
        </parse>
      ]
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      emitted = consume(conf, ['record 1'])

      assert_equal([{'message' => 'record 1'}], emitted.map { |_, _, r| r })
      assert_equal([[now.sec, now.nsec]], emitted.map { |_, t, _| [t.sec, t.nsec] })
    end
  end

  class MessageEncodingTest < self
    data("ltsv" => ["@type ltsv", "message:あ", "message:\xFF"],
         "custom parser" => ["@type none", "あ", "\xFF"],
         "text with the deprecated type parameter" => ["type text", "あ", "\xFF"])
    def test_marks_valid_utf8_as_utf8(data)
      parse_type, valid_value, invalid_value = data
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        kafka_message_key key
        add_headers true
        <parse>
          #{parse_type}
        </parse>
      ])
      router = RecordTimeTest::FakeRouter.new
      stub(d.instance).router { router }
      messages = [
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, valid_value.b, 'い'.b, 0, Time.now,
                                        {'う'.b => 'え'.b, 'か'.b => ['き'.b, 'く'.b]}),
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, invalid_value.b, "\xFF".b, 1, Time.now,
                                        {"\xFF".b => "\xFF".b}),
      ]
      d.instance.instance_variable_set(:@consumer, RecordTimeTest::FakeConsumer.new(d.instance, messages))
      d.instance.run

      assert_equal([{'message' => 'あ', 'key' => 'い', 'う' => 'え', 'か' => ['き', 'く']},
                    {'message' => "\xFF".b, 'key' => "\xFF".b, "\xFF".b => "\xFF".b}],
                   router.emitted.map { |_tag, _time, record| record })
    end
  end

  class MessageKeyTest < self
    data("format none" => ["format none", 'msg'],
         "the deprecated type text in <parse>" => ["<parse>\n type text\n</parse>", 'msg'],
         "<parse> with @type none" => ["<parse>\n @type none\n</parse>", 'message'])
    def test_top_level_message_key(data)
      parser_conf, expected_key = data
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        message_key msg
        #{parser_conf}
      ])
      router = RecordTimeTest::FakeRouter.new
      stub(d.instance).router { router }
      messages = [RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, 'hello', nil, 0, Time.now, {})]
      d.instance.instance_variable_set(:@consumer, RecordTimeTest::FakeConsumer.new(d.instance, messages))
      d.instance.run

      assert_equal([{expected_key => 'hello'}], router.emitted.map { |_tag, _time, record| record })
    end
  end

  class RecordTagTest < self
    class FakeRouter
      attr_reader :emitted, :frozen_tags

      def initialize
        @emitted = []
        @frozen_tags = []
      end

      def emit_stream(tag, es)
        records = []
        es.each { |time, record| records << record['message'] }
        @emitted << [tag, records]
        @frozen_tags << tag.frozen?
      end
    end

    def tagged_message(tag, message, offset)
      payload = {'tag' => tag, 'message' => message}.to_json
      RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, offset, Time.now, {})
    end

    def consume(messages, extra_conf = '', tag_source: 'record', parser: "@type json")
      d = @driver = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        tag_source #{tag_source}
        <parse>
          #{parser}
        </parse>
        #{extra_conf}
      ])
      router = @router = FakeRouter.new
      stub(d.instance).router { router }
      d.instance.instance_variable_set(:@consumer, RecordTimeTest::FakeConsumer.new(d.instance, messages))
      d.instance.run
      router.emitted
    end

    def test_configure_defaults
      d = create_driver
      assert_equal :topic, d.instance.tag_source
      assert_equal 'tag', d.instance.record_tag_key
    end

    data("without prefix and suffix" => ['', ['app.a', 'app.b']],
         "with prefix and suffix" => ["add_prefix prefix\nadd_suffix suffix",
                                      ['prefix.app.a.suffix', 'prefix.app.b.suffix']])
    def test_emits_stream_per_tag(data)
      extra_conf, (tag_a, tag_b) = data
      emitted = consume([tagged_message('app.a', 'record 1', 0),
                         tagged_message('app.b', 'record 2', 1),
                         tagged_message('app.a', 'record 3', 2)],
                        extra_conf)

      assert_equal([[tag_a, ['record 1', 'record 3']],
                    [tag_b, ['record 2']]],
                   emitted)
    end

    def test_record_tag_key
      payload = {'tag' => 'ignored', 'route' => 'app.a', 'message' => 'record 1'}.to_json
      emitted = consume([RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, 0, Time.now, {})],
                        'record_tag_key route')

      assert_equal([['app.a', ['record 1']]], emitted)
    end

    def test_skips_invalid_tag
      emitted = consume([tagged_message('app.a', 'record 1', 0),
                         tagged_message(7, 'record 2', 1),
                         RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, {'message' => 'record 3'}.to_json, nil, 2, Time.now, {}),
                         tagged_message('', 'record 4', 3),
                         tagged_message({'name' => 'app'}, 'record 5', 4),
                         RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, "{\"tag\":\"app.\xFF\",\"message\":\"record 6\"}".b, nil, 5, Time.now, {}),
                         tagged_message('app.b', 'record 7', 6)])

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 7']]], emitted)
      warnings = @driver.logs.select { |log| log.include?("skipped record with invalid tag in #{TOPIC_NAME}/0") }
      assert_equal(['offset=1', 'offset=2', 'offset=3', 'offset=4', 'offset=5'],
                   warnings.map { |log| log[/offset=\d+/] })
    end

    data("dot" => '.',
         "dot dot" => '..',
         "path traversal" => '../x',
         "slash" => 'a/b',
         "space" => 'a b',
         "250 characters" => 'a' * 250)
    def test_skips_tag_that_is_not_a_topic_name(tag)
      emitted = consume([tagged_message('app.a', 'record 1', 0),
                         tagged_message(tag, 'record 2', 1),
                         tagged_message('app.b', 'record 3', 2)])

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], emitted)
      warnings = @driver.logs.select { |log| log.include?("skipped record with invalid tag in #{TOPIC_NAME}/0") }
      assert_equal(['offset=1'], warnings.map { |log| log[/offset=\d+/] })
    end

    def test_emits_tag_of_249_characters
      tag = 'a' * 249
      emitted = consume([tagged_message(tag, 'record 1', 0)])

      assert_equal([[tag, ['record 1']]], emitted)
    end

    def test_skips_record_that_is_not_a_map
      emitted = consume([tagged_message('app.a', 'record 1', 0),
                         RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, '"a tag string"', nil, 1, Time.now, {}),
                         tagged_message('app.b', 'record 3', 2)])

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], emitted)
      warnings = @driver.logs.select { |log| log.include?("skipped record with invalid tag in #{TOPIC_NAME}/0") }
      assert_equal(['offset=1'], warnings.map { |log| log[/offset=\d+/] })
    end

    def test_skips_binary_tag_with_regexp_parser
      payloads = ["app.a record 1", "app.\xFF record 2".b, "app.b record 3"]
      messages = payloads.each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload.b, nil, i, Time.now, {})
      }
      emitted = consume(messages,
                        parser: "@type regexp\n expression /^(?<tag>[^ ]*) (?<message>.*)$/")

      assert_equal([['app.a', ['record 1']], ['app.b', ['record 3']]], emitted)
      warnings = @driver.logs.select { |log| log.include?("skipped record with invalid tag in #{TOPIC_NAME}/0") }
      assert_equal(['offset=1'], warnings.map { |log| log[/offset=\d+/] })
    end

    def test_tag_source_topic_emits_mutable_tag
      consume([tagged_message('app.a', 'record 1', 0)], 'add_prefix prefix', tag_source: 'topic')

      assert_equal([false], @router.frozen_tags)
    end

    def test_tag_source_record_emits_mutable_tag
      consume([tagged_message('app.a', 'record 1', 0)])

      assert_equal([false], @router.frozen_tags)
    end

    def test_tag_source_topic_ignores_tag_field
      emitted = consume([tagged_message('app.a', 'record 1', 0),
                         tagged_message('app.b', 'record 2', 1)],
                        tag_source: 'topic')

      assert_equal([[TOPIC_NAME, ['record 1', 'record 2']]], emitted)
    end
  end

  class BufferChunkOverflowTest < self
    # Like Fluentd, keeps the records that fit, and raises at the end of the first batch
    class OverflowingRouter < RecordTimeTest::FakeRouter
      def emit_stream(tag, es)
        super
        raise Fluent::Plugin::Buffer::BufferChunkOverflowError, "too large" if @emitted.size == 2
      end
    end

    def test_oversized_record_keeps_consumer_and_following_records
      d = create_driver(CONFIG + "max_batch_size 2\n")
      router = OverflowingRouter.new
      stub(d.instance).router { router }
      reconnected = false
      stub(d.instance).reconnect_consumer {
        reconnected = true
        d.instance.instance_variable_set(:@consumer, nil)
      }
      messages = %w[a b c].each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }
      d.instance.instance_variable_set(:@consumer, RecordTimeTest::FakeConsumer.new(d.instance, messages))

      d.instance.run

      assert_false reconnected
      assert_equal(%w[a b c], router.emitted.map { |_, _, record| record['message'] })
    end
  end

  class EmitErrorTest < self
    # Like an output that cannot format a record, fails on the batch with "bad"
    class FailingRouter < RecordTimeTest::FakeRouter
      def emit_stream(tag, es)
        raise JSON::GeneratorError, "cannot format" if es.any? { |_time, record| record['message'] == 'bad' }
        super
      end
    end

    def test_emit_error_keeps_consumer_and_following_records
      d = create_driver(CONFIG + "max_batch_size 2\n")
      router = FailingRouter.new
      stub(d.instance).router { router }
      reconnected = false
      stub(d.instance).reconnect_consumer {
        reconnected = true
        d.instance.instance_variable_set(:@consumer, nil)
      }
      messages = %w[a bad b c].each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }
      d.instance.instance_variable_set(:@consumer, RecordTimeTest::FakeConsumer.new(d.instance, messages))

      d.instance.run

      assert_false reconnected
      assert_equal(%w[b c], router.emitted.map { |_, _, record| record['message'] })
      assert_true d.logs.any? { |log| log.include?("Skipped records that could not be emitted from #{TOPIC_NAME}") && log.include?("cannot format") }
    end

    # Runs the messages through run, and checks that the consumer is not restarted
    def run_messages(d, messages)
      reconnected = false
      stub(d.instance).reconnect_consumer {
        reconnected = true
        d.instance.instance_variable_set(:@consumer, nil)
      }
      d.instance.instance_variable_set(:@consumer, RecordTimeTest::FakeConsumer.new(d.instance, messages))
      d.instance.run
      assert_false reconnected
    end

    def test_emit_error_emits_records_one_by_one
      d = create_driver(CONFIG + "max_batch_size 2\nemit_one_by_one_on_unrecoverable_error true\n")
      router = FailingRouter.new
      stub(d.instance).router { router }
      messages = %w[a bad b c].each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal(%w[a b c], router.emitted.map { |_, _, record| record['message'] })
      warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from #{TOPIC_NAME}/0") && log.include?("cannot format") }
      assert_equal(['offset=1'], warnings.map { |log| log[/offset=\d+/] })
    end

    data("by default" => [false, [['record 1', 'bad', 'record 3'], []], [], 1],
         "emit_one_by_one_on_unrecoverable_error" => [true, [['record 1', 'bad', 'record 3', 'record 1', 'bad', 'record 3'], ['record 1', 'record 3']], ['offset=1'], 0])
    def test_emit_error_with_copy_whose_second_store_fails(data)
      emit_one_by_one, expected_written, expected_record_warnings, expected_stream_warnings = data
      d = create_driver(CONFIG + "emit_one_by_one_on_unrecoverable_error #{emit_one_by_one}\n")
      router, stores = create_copy_router
      stub(d.instance).router { router }
      messages = ['record 1', 'bad', 'record 3'].each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal(expected_written, stores.map(&:written))
      record_warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from #{TOPIC_NAME}/0") }
      assert_equal(expected_record_warnings, record_warnings.map { |log| log[/offset=\d+/] })
      assert_equal(expected_stream_warnings, d.logs.count { |log| log.include?("Skipped records that could not be emitted from #{TOPIC_NAME}") })
    end

    def test_full_buffer_is_retried_with_records_built_again_from_messages
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        max_batch_size 2
        <parse>
          @type json
        </parse>
      ])
      output = OverflowOnceOutput.new
      router = create_parser_filter_router(output)
      stub(d.instance).router { router }
      mock(d.instance).sleep(1).once
      # FakeConsumer drops the consumer once the messages run out, and emit_events does not retry without one.
      # So the first batch of 2 fails and is retried, and the last message comes in a batch of its own.
      messages = parser_filter_payloads.values_at(0, 1, 3).each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal(parsed_records_without_the_3rd.first(3), output.written)
    end

    def test_full_buffer_is_retried_with_the_record_of_the_failed_attempt_when_it_is_not_parsed_again
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        kafka_message_key key
        max_batch_size 2
        <parse>
          @type json
        </parse>
      ])
      fail_second_parse_of_second_message(d.instance)
      output = KeyTakingOverflowOnceOutput.new
      router = Fluent::EventRouter.new(output, Fluent::Engine.root_agent)
      stub(d.instance).router { router }
      mock(d.instance).sleep(1).once
      # As above, the first batch of 2 fails and is retried while the consumer is still there.
      messages = keyed_payloads.each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, "k#{i + 1}", i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal(keyed_records, output.written)
    end

    def test_emit_error_emits_records_built_again_from_messages_one_by_one
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        time_source record
        emit_one_by_one_on_unrecoverable_error true
        <parse>
          @type json
        </parse>
      ])
      output = RecordOutput.new
      router = create_parser_filter_router(output)
      stub(d.instance).router { router }
      messages = parser_filter_payloads.each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal(parsed_records_without_the_3rd, output.written)
      warnings = d.logs.select { |log| log.include?("Skipped a record that could not be emitted from #{TOPIC_NAME}/0") }
      assert_equal(['offset=2'], warnings.map { |log| log[/offset=\d+/] })
    end

    # A message with several events. Only the second event fails, so the records are built again by their position.
    def test_emit_error_emits_events_of_one_message_built_again_one_by_one
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        emit_one_by_one_on_unrecoverable_error true
        <parse>
          @type multiline
          format1 /^(?<message>[a-z]+)$/
        </parse>
      ])
      router, stores = create_copy_router
      stub(d.instance).router { router }
      messages = ["a\nbad", 'c'].each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
    end

    # The parser raises after the first event of a message. Building the records again keeps the events before the error.
    def test_emit_error_keeps_events_before_parser_error_when_building_records_again
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        emit_one_by_one_on_unrecoverable_error true
        <parse>
          @type multiline
          format1 /^(?<time>\\S+) (?<message>[a-z]+)$/
          time_format %Y-%m-%dT%H:%M:%S%z
        </parse>
      ])
      router, stores = create_copy_router
      stub(d.instance).router { router }
      values = ["2020-11-11T07:58:58+0000 a\nnotatime b", '2020-11-11T07:58:58+0000 bad', '2020-11-11T07:58:58+0000 c']
      messages = values.each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }

      run_messages(d, messages)

      assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
    end

    def test_emit_error_parses_each_message_once_when_building_records_again
      d = create_driver(%[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        emit_one_by_one_on_unrecoverable_error true
        <parse>
          @type multiline
          format1 /^(?<message>[a-z]+)$/
        </parse>
      ])
      parser = d.instance.instance_variable_get(:@parser_proc)
      calls = 0
      d.instance.instance_variable_set(:@parser_proc, Proc.new { |msg, &block|
        calls += 1
        parser.call(msg, &block)
      })
      router, stores = create_copy_router
      stub(d.instance).router { router }

      run_messages(d, [RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, "a\nbad\nc", nil, 0, Time.now, {})])

      assert_equal([['a', 'bad', 'c', 'a', 'bad', 'c'], ['a', 'c']], stores.map(&:written))
      assert_equal(2, calls)
    end
  end

  class ShutdownTest < self
    # A buffered output that keeps the records that it writes
    class BufferedStoreOutput < Fluent::Plugin::Output
      Fluent::Plugin.register_output('rdkafka_group_test_buffered_store', self)

      attr_reader :written

      def initialize
        super
        @written = []
      end

      def write(chunk)
        chunk.each { |_time, record| @written << record }
      end
    end

    # Returns the messages once the test lets it start, then nothing
    class StartedConsumer
      def initialize(messages, started)
        @messages = messages
        @started = started
      end

      def poll(_timeout)
        @started.pop if @started
        @started = nil
        return @messages.shift unless @messages.empty?

        sleep 0.01
        nil
      end

      def close
      end
    end

    # Fails every poll, like a subscription to a topic that does not exist
    class FailingConsumer
      def initialize(input, polled, wait_for_stop: false)
        @input = input
        @polled = polled
        @wait_for_stop = wait_for_stop
      end

      def poll(_timeout)
        @polled << true
        if @wait_for_stop
          sleep 0.01 until @input.stopped?
        end
        raise Rdkafka::RdkafkaError.new(3)
      end

      def close
      end
    end

    def configure_agent(buffer_conf, source_conf = "")
      agent = Fluent::Engine.root_agent
      agent.configure(Fluent::Config.parse(<<~CONF, 'test.conf'))
        <source>
          @type rdkafka_group
          topics #{TOPIC_NAME}
          kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
          #{source_conf}
          <parse>
            @type none
          </parse>
        </source>
        #{match_conf(buffer_conf)}
      CONF
      agent
    end

    def match_conf(buffer_conf)
      <<~CONF
        <match **>
          @type rdkafka_group_test_buffered_store
          #{buffer_conf}
        </match>
      CONF
    end

    # The input gets the messages once started gets a value. Its first sleep before the retry of a full buffer
    # lasts until Fluentd stops and wakes the thread up. Returns the queue that gets a value for that sleep.
    def stub_consumer_and_retry_sleep(input, payloads, started)
      messages = payloads.each_with_index.map { |payload, i|
        RecordTimeTest::FakeMessage.new(TOPIC_NAME, 0, payload, nil, i, Time.now, {})
      }
      stub(input).setup_consumer { StartedConsumer.new(messages, started) }
      retrying = Queue.new
      stub(input).sleep { |sec|
        next Kernel.sleep(sec) if input.stopped?
        retrying << true
        Kernel.sleep
      }
      retrying
    end

    # Calls the block before each message is parsed again for a retry
    def before_rebuild(input, message_count)
      parser = input.instance_variable_get(:@parser_proc)
      parses = 0
      input.instance_variable_set(:@parser_proc, Proc.new { |msg, &block|
        yield if (parses += 1) > message_count
        parser.call(msg, &block)
      })
    end

    def test_records_waiting_to_retry_full_buffer_are_emitted_when_fluentd_stops
      agent = configure_agent(<<~CONF)
        <buffer tag>
          @type memory
          chunk_limit_size 1k
          total_limit_size 1k
          flush_mode interval
          flush_interval 60s
          flush_thread_burst_interval 0.01
          flush_at_shutdown true
        </buffer>
      CONF
      input = agent.inputs.first
      output = agent.outputs.first

      payloads = %w[a b c]
      started = Queue.new
      retrying = stub_consumer_and_retry_sleep(input, payloads, started)
      # Like the rebuild of a large batch, take a while to build the records again before the retry
      before_rebuild(input, payloads.size) { sleep 0.2 }

      agent.start
      begin
        # Two staged chunks fill the buffer, so that the batch fails with BufferOverflowError.
        # No chunk is queued, so the flush thread cannot make room before force_flush.
        %w[fill1 fill2].each { |tag| output.emit_events(tag, Fluent::OneEventStream.new(Fluent::Engine.now, {'fill' => 'x' * 600})) }
        assert_false output.buffer.storable?

        started << true
        assert_true retrying.pop(timeout: 10)
        # The buffer has room again, and Fluentd stops while the input waits to retry
        output.force_flush
        timeout_at = Fluent::Clock.now + 10
        sleep 0.01 until output.buffer.storable? || Fluent::Clock.now > timeout_at
        assert_true output.buffer.storable?
      ensure
        started.close
        agent.shutdown
      end

      assert_equal(payloads, output.written.filter_map { |record| record['message'] })
    end

    def test_records_that_need_the_flush_at_shutdown_to_get_room_are_kept
      Dir.mktmpdir do |dir|
        buffer_conf = <<~CONF
          <buffer time>
            @type file
            path #{dir}/buffer
            timekey 1h
            chunk_limit_size 1k
            total_limit_size 1k
            flush_thread_burst_interval 0.01
            flush_at_shutdown true
          </buffer>
        CONF
        agent = configure_agent(buffer_conf)
        input = agent.inputs.first
        output = agent.outputs.first

        payloads = %w[a b c]
        started = Queue.new
        retrying = stub_consumer_and_retry_sleep(input, payloads, started)
        # The retry after shutdown comes once the outputs have made room
        before_rebuild(input, payloads.size) do
          timeout_at = Fluent::Clock.now + 5
          sleep 0.01 until !input.shutdown? || output.buffer.storable? || Fluent::Clock.now > timeout_at
        end

        agent.start
        begin
          # The staged chunks of this hour and of the next one fill the buffer.
          # Their time has not come, so nothing makes room before the flush at shutdown.
          now = Fluent::Engine.now
          [now, now + 3600].each { |time| output.emit_events('fill', Fluent::OneEventStream.new(time, {'fill' => 'x' * 600})) }
          assert_false output.buffer.storable?

          started << true
          assert_true retrying.pop(timeout: 10)
        ensure
          started.close
          agent.shutdown
        end
        assert_true input.shutdown?
        written = output.written

        # The records that the flush at shutdown did not write are in the file buffer for the next start
        Fluent::Test.setup
        agent = Fluent::Engine.root_agent
        agent.configure(Fluent::Config.parse(match_conf(buffer_conf), 'test.conf'))
        agent.start
        agent.shutdown
        written += agent.outputs.first.written

        assert_equal(payloads, written.filter_map { |record| record['message'] })
      end
    end

    data("the buffer is still full before shutdown starts" => 0,
         "the buffer is still full while shutdown waits" => 0.2)
    def test_full_buffer_is_retried_once_after_shutdown_returns(rebuild_seconds)
      agent = configure_agent(<<~CONF)
        <buffer tag>
          @type memory
          flush_mode interval
          flush_interval 60s
        </buffer>
      CONF
      input = agent.inputs.first
      output = agent.outputs.first

      started = Queue.new
      retrying = stub_consumer_and_retry_sleep(input, %w[a], started)
      before_rebuild(input, 1) { sleep rebuild_seconds }

      agent.start
      begin
        # The flush at shutdown takes long enough for more than one retry
        stub.proxy(output).before_shutdown { sleep 1.2 }
        # Nothing makes room in this buffer. Note for each emit whether the input has shut down.
        emits = []
        stub(output).emit_events { |_tag, _es|
          emits << input.shutdown?
          raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
        }
        started << true
        assert_true retrying.pop(timeout: 10)
      ensure
        started.close
        agent.shutdown
      end

      # The first emit, the retry that shutdown waits for, and the one after it
      assert_equal([false, false, true], emits)
    end

    data("the thread sleeps before it connects again" => false,
         "an error while Fluentd stops" => true)
    def test_shutdown_does_not_wait_for_reconnect(wait_for_stop)
      agent = configure_agent("", "retry_wait_seconds 30")
      input = agent.inputs.first

      polled = Queue.new
      consumers = []
      stub(input).setup_consumer {
        consumers << FailingConsumer.new(input, polled, wait_for_stop: wait_for_stop)
        consumers.last
      }
      reconnecting = Queue.new
      stub(input).sleep { |sec|
        reconnecting << sec
        Kernel.sleep(sec)
      }

      agent.start
      begin
        assert_true polled.pop(timeout: 10)
        assert_equal 30, reconnecting.pop(timeout: 10) unless wait_for_stop
      ensure
        stopping_at = Fluent::Clock.now
        agent.shutdown
        elapsed = Fluent::Clock.now - stopping_at
      end

      assert_operator(elapsed, :<, 5)
      assert_true input.shutdown?
      assert_equal 1, consumers.size
    end
  end

  class ConsumeTest < self
    TOPIC_NAME = "kafka-input-#{SecureRandom.uuid}"

    def setup
      @kafka = Kafka.new(["localhost:9092"], client_id: 'kafka')
      @producer = @kafka.producer
      @kafka.create_topic(TOPIC_NAME)
    end

    def teardown
      @kafka.delete_topic(TOPIC_NAME)
      @kafka.close
    end

    def test_consume
      conf = %[
        topics #{TOPIC_NAME}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        <parse>
          @type none
        </parse>
      ]

      d = create_driver(conf)

      d.run(expect_records: 1, timeout: 10) do
        sleep 0.1
        @producer.produce("Hello, fluent-plugin-kafka!", topic: TOPIC_NAME)
        @producer.deliver_messages
      end

      expected = {'message'  => 'Hello, fluent-plugin-kafka!'}
      assert_equal expected, d.events[0][2]
    end
  end

  class ConsumeTopicWithRegexpTest < self
    TOPIC_NAME1       = "kafka-input-1-#{SecureRandom.uuid}"
    TOPIC_NAME2       = "kafka-input-22-#{SecureRandom.uuid}"
    UNMATCHED_TOPIC   = "kafka-input-333-#{SecureRandom.uuid}"

    TOPIC_NAME_REGEXP = "/kafka-input-[0-9]{1,2}-.*/"

    def setup
      @kafka = Kafka.new(["localhost:9092"], client_id: 'kafka')
      @producer = @kafka.producer
      @kafka.create_topic(TOPIC_NAME1)
      @kafka.create_topic(TOPIC_NAME2)
      @kafka.create_topic(UNMATCHED_TOPIC)
    end

    def teardown
      @kafka.delete_topic(TOPIC_NAME1)
      @kafka.delete_topic(TOPIC_NAME2)
      @kafka.delete_topic(UNMATCHED_TOPIC)
      @kafka.close
    end

    def test_consume_with_regexp
      conf = %[
        topics #{TOPIC_NAME_REGEXP}
        kafka_configs {"bootstrap.servers": "localhost:9092", "group.id": "test_group"}
        <parse>
          @type none
        </parse>
      ]
      d = create_driver(conf)

      d.run(expect_records: 2, timeout: 10) do
        sleep 0.1
        @producer.produce("Hello, fluent-plugin-kafka! in topic 1", topic: TOPIC_NAME1)
        @producer.produce("Hello, fluent-plugin-kafka! in topic 2", topic: TOPIC_NAME2)
        @producer.produce("Should be ignored", topic: UNMATCHED_TOPIC)
        @producer.deliver_messages
      end
      expected_message_pattern = /Hello, fluent-plugin-kafka! in topic [12]/
      assert_equal 2, d.events.size
      assert_match(expected_message_pattern, d.events[0][2]['message'])
      assert_match(expected_message_pattern, d.events[1][2]['message'])
    end
  end
end
