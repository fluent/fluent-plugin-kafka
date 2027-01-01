require 'helper'
require 'fluent/version'
require 'fluent/test/helpers'
require 'fluent/test/driver/output'
require 'open3'
require 'rbconfig'

class RdkafkaOutputTest < Test::Unit::TestCase
  include Fluent::Test::Helpers

  def have_rdkafka
    begin
      require 'fluent/plugin/out_rdkafka'
      true
    rescue LoadError
      false
    end
  end

  def setup
    omit_unless(have_rdkafka, "rdkafka isn't installed")
    Fluent::Test.setup
  end

  def base_config(params = {})
    config_element('ROOT', '', {"@type" => "rdkafka",
                                "brokers" => "localhost:9092"}.merge(params), [])
  end

  def create_driver(conf = base_config)
    Fluent::Test::Driver::Output.new(Fluent::KafkaOutputBuffered2).configure(conf)
  end

  def test_configure
    d = create_driver

    assert_equal 'localhost:9092', d.instance.brokers
  end

  def test_attr_output_data_type_separates_fields_with_tab
    producer = write_records([{"message" => "hello", "level" => "info"}], "output_data_type" => "attr:message,level")

    assert_equal ["hello\tinfo"], producer.produced.collect { |message| message[:payload] }
  end

  data("utc" => [{"utc" => "true"}, "%Y-%m-%dT%H:%M:%SZ", "2023-11-14T22:13:20Z"],
       "localtime false" => [{"localtime" => "false"}, "%Y-%m-%dT%H:%M:%S%z", "2023-11-14T22:13:20+0000"],
       "timezone" => [{"timezone" => "-05:00"}, "%Y-%m-%dT%H:%M:%S%z", "2023-11-14T17:13:20-0500"],
       "local default" => [{}, "%Y-%m-%dT%H:%M:%S%z", "2023-11-15T07:13:20+0900"])
  def test_output_include_time_zone(data)
    options, format, expected = data
    with_timezone("Asia/Tokyo") do
      ["json", "out_file"].each do |type|
        params = {"output_data_type" => type, "output_include_time" => "true", "time_format" => format}
        producer = write_records([{"message" => "hello"}], params.merge(options), 1_700_000_000)
        payload = producer.produced.first[:payload]
        if type == "out_file"
          timestamp, _, payload = payload.split("\t", 3)
          assert_equal expected, timestamp
        end
        assert_equal expected, JSON.parse(payload)["time"], type
      end
    end
  end

  data("json" => "json", "out_file" => "out_file")
  def test_output_include_time_without_time_format(type)
    with_timezone("Asia/Tokyo") do
      producer = write_records([{"message" => "hello"}],
                               {"output_data_type" => type, "output_include_time" => "true", "utc" => "true"},
                               1_700_000_000)
      payload = producer.produced.first[:payload]
      assert_equal 1_700_000_000, JSON.parse(payload.split("\t").last)["time"]
    end
  end

  def test_output_include_time_preserves_subseconds
    times = [123, 456].map { |ms| Fluent::EventTime.new(1_700_000_000, ms * 1_000_000) }
    params = {"output_data_type" => "json", "output_include_time" => "true", "time_format" => "%S.%3L"}
    producer = write_events(times.map { |time| [time, {"message" => "hello"}] }, params)
    assert_equal ["20.123", "20.456"], producer.produced.map { |message| JSON.parse(message[:payload])["time"] }
  end

  data("float" => ["UTC", {"timezone" => "+09:00"}, "%Y-%m-%dT%H:%M:%S.%L%z",
                   [1_700_000_000.5], ["2023-11-15T07:13:20.500+0900"]],
       "daylight saving time" => ["Asia/Tokyo", {"timezone" => "America/New_York"}, "%Y-%m-%dT%H:%M:%S%z",
                                  [1_699_162_200], ["2023-11-05T01:30:00-0400"]],
       "repeated hour" => ["UTC", {"timezone" => "America/New_York"}, "%H:%M %Z",
                           [1_699_162_200, 1_699_165_800], ["01:30 EDT", "01:30 EST"]],
       "before 1969" => ["UTC", {"utc" => "true"}, "%Y-%m-%d", [-315_619_200], ["1960-01-01"]])
  def test_output_include_time_formats_event_times(data)
    zone, options, format, times, expected = data
    with_timezone(zone) do
      params = {"output_data_type" => "json", "output_include_time" => "true", "time_format" => format}
      events = times.map { |time| [time, {"message" => "hello"}] }
      producer = write_events(events, params.merge(options))
      assert_equal expected, producer.produced.map { |message| JSON.parse(message[:payload])["time"] }
    end
  end

  data("attr" => {"output_data_type" => "attr:message"},
       "tsv" => {"output_data_type" => "tsv", "keys" => "time,message"},
       "csv" => {"output_data_type" => "csv", "fields" => "time,message"},
       "ltsv" => {"output_data_type" => "ltsv"})
  def test_output_include_time_with_binary_and_utf8_fields(options)
    params = {"output_include_time" => "true", "utc" => "true", "time_format" => "%Y年%m月%d日"}
    records = [{"message" => "こんにちは".b}, {"message" => "こんにちは"}]
    producer = write_records(records, params.merge(options), 1_700_000_000)
    payloads = producer.produced.map { |message| message[:payload].b }
    assert_equal 2, payloads.size
    assert_include payloads.first, "2023年11月14日".b
    assert_include payloads.first, "こんにちは".b
    assert_equal payloads.first, payloads.last
  end

  def test_output_include_time_rejects_invalid_timezone
    params = {"output_include_time" => "true", "time_format" => "%Y", "timezone" => "Invalid/Zone"}
    assert_raise(Fluent::ConfigError) { create_driver(base_config(params)) }
  end

  def test_configure_ssl_ca_cert
    d = create_driver(base_config("ssl_ca_cert" => "/path/to/ca_cert.pem"))

    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_equal '/path/to/ca_cert.pem', config[:"ssl.ca.location"]
  end

  def test_configure_ssl_ca_certs_from_system
    d = create_driver(base_config("ssl_ca_certs_from_system" => "true"))

    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_nil config[:"ssl.ca.location"]
  end

  def test_configure_ssl_client_cert_without_ca_cert
    d = create_driver(base_config("ssl_client_cert" => "/path/to/cert.pem",
                                  "ssl_client_cert_key" => "/path/to/key.pem"))

    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_equal '/path/to/cert.pem', config[:"ssl.certificate.location"]
    assert_equal '/path/to/key.pem', config[:"ssl.key.location"]
    assert_nil config[:"ssl.ca.location"]
  end

  def test_configure_ssl_verify_hostname_default
    d = create_driver(base_config("ssl_ca_cert" => "/path/to/ca_cert.pem"))

    config = d.instance.build_config

    assert_equal 'SSL', config[:"security.protocol"]
    assert_equal 'https', config[:"ssl.endpoint.identification.algorithm"]
    assert_equal true, config[:"enable.ssl.certificate.verification"]
  end

  def test_configure_ssl_verify_hostname_false
    d = create_driver(base_config("ssl_ca_cert" => "/path/to/ca_cert.pem",
                                  "ssl_verify_hostname" => "false"))

    config = d.instance.build_config

    assert_equal 'none', config[:"ssl.endpoint.identification.algorithm"]
    assert_equal true, config[:"enable.ssl.certificate.verification"]
  end

  def test_configure_without_ssl_has_no_endpoint_identification
    config = create_driver.instance.build_config

    assert_equal 'PLAINTEXT', config[:"security.protocol"]
    assert_nil config[:"ssl.endpoint.identification.algorithm"]
    assert_nil config[:"enable.ssl.certificate.verification"]
  end

  def test_configure_sasl_gssapi_over_ssl
    d = create_driver(base_config("principal" => "testuser@EXAMPLE.COM",
                                  "ssl_client_cert" => "/path/to/cert.pem",
                                  "ssl_client_cert_key" => "/path/to/key.pem"))

    config = d.instance.build_config

    assert_equal 'SASL_SSL', config[:"security.protocol"]
    assert_equal 'GSSAPI', config[:"sasl.mechanisms"]
  end

  class DummyDeliveryHandle
    attr_reader :waited

    def wait(**)
      @waited = true
    end
  end

  class DummyProducer
    attr_reader :produced, :handles

    def initialize
      @produced = []
      @handles = []
    end

    # Raises what the rdkafka FFI binding raises: the partition must be an
    # int32 and the key must respond to #bytesize
    def produce(topic:, payload:, key:, partition:, timestamp:)
      unless partition.nil?
        raise TypeError, "no implicit conversion of #{partition.class} into Integer" unless partition.is_a?(Integer)
        raise RangeError, "integer #{partition} too big to convert to 'int'" unless (-2**31..2**31 - 1).cover?(partition)
      end
      key.bytesize unless key.nil?

      @produced << {payload: payload, key: key, partition: partition}
      @handles << DummyDeliveryHandle.new
      @handles.last
    end

    def close(timeout)
      @closed = true
    end

    def closed?
      !!@closed
    end
  end

  def write_records(records, params = {}, time = event_time)
    write_events(records.map { |record| [time, record] }, params)
  end

  def write_events(events, params)
    d = create_driver(base_config({"default_topic" => "kitagawakeiko"}.merge(params)))
    producer = DummyProducer.new
    stub(d.instance).get_producer { producer }
    metadata = Fluent::Plugin::Buffer::Metadata.new(nil, nil, {key: 'test'})
    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(metadata)
    packer = Fluent::MessagePackFactory.msgpack_packer
    events.each { |event| packer.write(event) }
    chunk.append([packer.to_s])
    d.instance.write(chunk)
    producer
  end

  data("text" => "text", "gzip" => "gzip", "zstd" => "zstd")
  def test_write_chunk_with_buffer_compress(compress)
    if compress == "zstd"
      omit_if(Gem::Version.new(Fluent::VERSION) < Gem::Version.new("1.19.0"), "Fluentd v1.19 or later is needed")
    end
    conf = config_element('ROOT', '', {"brokers" => "localhost:9092", "default_topic" => "kitagawakeiko"},
                          [config_element('buffer', '', {"compress" => compress})])
    d = create_driver(conf)
    producer = DummyProducer.new
    stub(d.instance).get_producer { producer }
    event_stream = Fluent::MultiEventStream.new([event_time] * 2, [{"a" => "b"}, {"a" => "c"}])
    forwarded = Fluent::CompressedMessagePackEventStream.new(event_stream.to_compressed_msgpack_stream)
    d.instance.emit_events('test', Fluent::MultiEventStream.new)
    assert_empty d.instance.buffer.stage
    [event_stream, forwarded].each { |es| d.instance.emit_events('test', es) }
    d.instance.buffer.enqueue_all
    d.instance.write(d.instance.buffer.dequeue_chunk)

    assert_equal ['{"a":"b"}', '{"a":"c"}'] * 2, producer.produced.collect { |message| message[:payload] }
  end

  def test_write_skips_event_over_max_send_limit_bytes
    producer = nil
    assert_nothing_raised {
      producer = write_records([{"a" => "b"}, {"a" => "c" * 100}, {"a" => "d"}], "max_send_limit_bytes" => "50")
    }

    assert_equal ['{"a":"b"}', '{"a":"d"}'], producer.produced.collect { |message| message[:payload] }
    assert_equal [true, true], producer.handles.collect(&:waited)
  end

  data("non numeric partition" => "not-a-number",
       "hexadecimal partition" => "0x10",
       "float partition" => 3.9,
       "negative partition" => -2,
       "out of int32 range" => 2**31)
  def test_write_skips_event_with_invalid_partition(partition)
    producer = nil
    assert_nothing_raised {
      producer = write_records([{"a" => "b"}, {"a" => "c", "partition" => partition}, {"a" => "d"}])
    }

    assert_equal ['{"a":"b"}', '{"a":"d"}'], producer.produced.collect { |message| message[:payload] }
  end

  def test_write_keeps_event_with_zero_padded_partition
    producer = write_records([{"a" => "b", "partition" => "010"}])

    assert_equal [10], producer.produced.collect { |message| message[:partition] }
  end

  def test_write_converts_non_string_message_key
    producer = write_records([{"a" => "b", "message_key" => 12345}])

    assert_equal ["12345"], producer.produced.collect { |message| message[:key] }
  end

  def test_write_does_not_wait_when_poll_timeout_is_zero
    producer = write_records([{"a" => "b"}], "rdkafka_delivery_handle_poll_timeout" => "0")

    assert_equal [nil], producer.handles.collect(&:waited)
  end

  # The thread that polls the native producer: on its client in rdkafka 0.12
  # and on its native kafka since 0.13.
  def polling_thread(producer)
    [producer.instance_variable_get(:@client), producer.instance_variable_get(:@native_kafka)].compact.
      map { |owner| owner.instance_variable_get(:@polling_thread) }.compact.first
  end

  def test_shutdown_closes_real_producer
    d = create_driver(base_config("brokers" => "127.0.0.1:1",
                                  "default_topic" => "kitagawakeiko",
                                  "rdkafka_delivery_handle_poll_timeout" => "0",
                                  "rdkafka_options" => '{"message.timeout.ms":1000}'))
    producers = []
    stub.proxy(d.instance).get_producer { |producer| producers << producer; producer }

    assert_nothing_raised do
      d.run(default_tag: "test", timeout: 30) do
        d.feed(event_time, {"a" => "b"})
      end
    end

    assert_equal 1, producers.size
    producer = producers.first
    assert_true producer.closed? if producer.respond_to?(:closed?)
    assert_false polling_thread(producer).alive?
    assert_equal({}, d.instance.instance_variable_get(:@producers))
  end

  # Fluentd stops the flush threads in after_shutdown, so a flush thread can
  # still create a producer after shutdown.
  def test_close_closes_producer_created_after_shutdown
    d = create_driver
    producers = []
    stub(d.instance.instance_variable_get(:@rdkafka)).producer { DummyProducer.new.tap { |producer| producers << producer } }

    d.instance.start
    d.instance.stop
    d.instance.before_shutdown
    d.instance.shutdown
    Thread.new { d.instance.get_producer }.join
    d.instance.after_shutdown
    d.instance.close

    assert_equal 1, producers.size
    assert_true producers.first.closed?
    assert_equal({}, d.instance.instance_variable_get(:@producers))
  ensure
    d.instance.terminate if d
  end

  # The wakeup from after_shutdown is lost when a flush thread is inside write,
  # so the thread must not wait for the next flush or retry afterwards.
  def test_next_flush_time_does_not_wait_after_flush_threads_are_asked_to_stop
    d = create_driver
    d.instance.start
    assert_operator d.instance.next_flush_time, :>, Time.now
    d.instance.stop
    d.instance.before_shutdown
    d.instance.shutdown
    d.instance.after_shutdown

    assert_operator d.instance.next_flush_time, :<=, Time.now
  ensure
    d.instance.close if d
    d.instance.terminate if d
  end

  # Returns the file that defines Rdkafka::Producer#close after requiring
  # the plugins in this order, in a fresh Ruby process.
  def producer_close_location(*plugins)
    script = <<~RUBY
      require 'bundler/setup'
      #{plugins.map { |plugin| "require 'fluent/plugin/#{plugin}'" }.join("\n")}
      puts Rdkafka::Producer.instance_method(:close).source_location.first
    RUBY
    stdout, stderr, status = Open3.capture3(RbConfig.ruby, '-I', File.expand_path('../../lib', __dir__), '-e', script)
    assert_true(status.success?, stderr)
    stdout.chomp
  end

  def test_both_plugins_use_the_same_close_patch
    expected = producer_close_location("out_rdkafka2")
    assert_match(%r{/rdkafka_patch/}, expected)
    assert_equal expected, producer_close_location("out_rdkafka")
    assert_equal expected, producer_close_location("out_rdkafka", "out_rdkafka2")
    assert_equal expected, producer_close_location("out_rdkafka2", "out_rdkafka")
  end
end
