require 'helper'
require 'fluent/output'
require 'fluent/version'
require 'fluent/test/helpers'
require 'tmpdir'

class KafkaBufferedOutputTest < Test::Unit::TestCase
  include Fluent::Test::Helpers
  include RubyKafkaSSLParamsTestHelper

  def setup
    Fluent::Test.setup
  end

  BASE_CONFIG = %[
    type kafka_buffered
  ]

  CONFIG = BASE_CONFIG + %[
    default_topic kitagawakeiko
    brokers localhost:9092
  ]

  def create_driver(conf = CONFIG, tag='test')
    Fluent::Test::BufferedOutputTestDriver.new(Fluent::KafkaOutputBuffered, tag).configure(conf)
  end

  class DummyProducer
    attr_reader :produced

    def initialize
      @produced = []
    end

    def produce_for_buffered(value, key:, topic:, partition:, partition_key:, create_time:)
      @produced << {value: value, key: key, partition_key: partition_key, partition: partition, topic: topic}
    end

    # Kafka::Producer#deliver_messages passes the topics to this check before
    # it talks to a broker.
    def deliver_messages
      cluster = Kafka::Cluster.new(seed_brokers: ["kafka://localhost:9092"], broker_pool: nil, logger: Logger.new(nil))
      def cluster.refresh_metadata!; end
      cluster.add_target_topics(@produced.collect { |message| message[:topic] })
    end
  end

  def write_records(records)
    d = create_driver
    producer = DummyProducer.new
    stub(d.instance).get_producer { producer }
    metadata = Fluent::Plugin::Buffer::Metadata.new(nil, nil, {key: 'test'})
    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(metadata)
    chunk.append(records.map { |record| [event_time, record].to_msgpack })
    d.instance.write(chunk)
    producer.produced
  end

  data("non numeric partition" => "not-a-number",
       "hash partition" => {"x" => 1},
       "negative partition" => -2,
       "out of int32 range" => 2**31)
  def test_write_skips_event_with_invalid_partition(partition)
    produced = nil
    assert_nothing_raised {
      produced = write_records([{"a" => "b"}, {"a" => "c", "partition" => partition}, {"a" => "d"}])
    }

    assert_equal ['{"a":"b"}', '{"a":"d"}'], produced.collect { |message| message[:value] }
  end

  def test_write_keeps_event_with_zero_padded_partition
    produced = write_records([{"a" => "b", "partition" => "010"}])

    assert_equal [10], produced.collect { |message| message[:partition] }
  end

  data("integer" => [123, "123"],
       "float" => [1.5, "1.5"],
       "boolean" => [true, "true"],
       "string" => ["abc", "abc"])
  def test_write_converts_keys_to_string(data)
    value, expected = data
    produced = nil
    assert_nothing_raised {
      produced = write_records([
        {"message_key" => value, "partition_key" => value},
        {"message_key" => value},
        {"partition_key" => value},
      ])
    }

    assert_equal [[expected, expected], [expected, nil], [nil, expected]],
                 produced.collect { |message| [message[:key], message[:partition_key]] }
  end

  data("empty" => "",
       "integer" => 123,
       "hash" => {"x" => 1})
  def test_write_skips_event_with_invalid_topic(topic)
    produced = nil
    assert_nothing_raised {
      produced = write_records([{"a" => "b"}, {"a" => "c", "topic" => topic}, {"a" => "d", "topic" => "other"}])
    }

    assert_equal [['{"a":"b"}', "kitagawakeiko"], ['{"a":"d","topic":"other"}', "other"]],
                 produced.collect { |message| [message[:value], message[:topic]] }
  end

  def test_write_fails_chunk_with_empty_default_topic
    # default_topic without a value is an empty String
    d = create_driver(BASE_CONFIG + %[
      default_topic
      brokers localhost:9092
    ])
    stub(d.instance).get_producer { DummyProducer.new }
    metadata = Fluent::Plugin::Buffer::Metadata.new(nil, nil, {key: 'test'})
    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(metadata)
    chunk.append([[event_time, {"a" => "b"}].to_msgpack])

    assert_equal "", d.instance.default_topic
    assert_raise(ArgumentError) { d.instance.write(chunk) }
  end

  data("text" => "text", "gzip" => "gzip", "zstd" => "zstd")
  def test_write_chunk_with_buffer_compress(compress)
    if compress == "zstd"
      omit_if(Gem::Version.new(Fluent::VERSION) < Gem::Version.new("1.19.0"), "Fluentd v1.19 or later is needed")
    end
    conf = config_element('ROOT', '', {"brokers" => "localhost:9092", "default_topic" => "kitagawakeiko"},
                          [config_element('buffer', '', {"compress" => compress})])
    d = Fluent::Test::Driver::Output.new(Fluent::KafkaOutputBuffered).configure(conf)
    producer = DummyProducer.new
    stub(d.instance).get_producer { producer }
    event_stream = Fluent::MultiEventStream.new([event_time] * 2, [{"a" => "b"}, {"a" => "c"}])
    forwarded = Fluent::CompressedMessagePackEventStream.new(event_stream.to_compressed_msgpack_stream)
    d.instance.emit_events('test', Fluent::MultiEventStream.new)
    assert_empty d.instance.buffer.stage
    [event_stream, forwarded].each { |es| d.instance.emit_events('test', es) }
    d.instance.buffer.enqueue_all
    d.instance.write(d.instance.buffer.dequeue_chunk)

    assert_equal ['{"a":"b"}', '{"a":"c"}'] * 2, producer.produced.collect { |message| message[:value] }
  end

  def test_configure
    assert_nothing_raised(Fluent::ConfigError) {
      create_driver(BASE_CONFIG)
    }

    assert_nothing_raised(Fluent::ConfigError) {
      create_driver(CONFIG)
    }

    assert_nothing_raised(Fluent::ConfigError) {
      create_driver(CONFIG + %[
        buffer_type memory
      ])
    }

    d = create_driver
    assert_equal 'kitagawakeiko', d.instance.default_topic
    assert_equal 'localhost:9092', d.instance.brokers
  end

  def test_format
    d = create_driver
  end

  data("crc32" => "crc32",
      "murmur2" => "murmur2")
  def test_partitioner_hash_function(data)
    hash_type = data
    d = create_driver(CONFIG + %[partitioner_hash_function #{hash_type}])
    assert_nothing_raised do
      d.instance.refresh_client
    end
  end

  data(SASL_PARAMS)
  def test_refresh_client_passes_ssl_params(sasl_params)
    Dir.mktmpdir do |dir|
      ssl_params, expected = ssl_params_with_files(dir)
      d = create_driver(CONFIG + params_to_conf(ssl_params.merge(sasl_params)))
      options = capture_kafka_new_options {
        assert_raise(KafkaNewCalled) {
          d.instance.refresh_client
        }
      }

      assert_equal(expected, options.slice(*expected.keys))
    end
  end

  def test_mutli_worker_support
    d = create_driver
    assert_equal true, d.instance.multi_workers_ready?

  end

  def test_write
    d = create_driver
    time = Time.parse("2011-01-02 13:14:15 UTC").to_i
    d.emit({"a"=>1}, time)
    d.emit({"a"=>2}, time)
  end
end
