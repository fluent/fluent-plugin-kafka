require 'helper'
require 'fluent/output'
require 'tmpdir'

class KafkaOutputTest < Test::Unit::TestCase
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
    Fluent::Test::BufferedOutputTestDriver.new(Fluent::KafkaOutput, tag).configure(conf)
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

  class BufferOverflowProducer
    attr_reader :delivered

    def initialize(max_bytesize: nil, broker_max_bytesize: nil, broker_error: Kafka::MessageSizeTooLarge)
      @buffer = []
      @delivered = []
      @max_bytesize = max_bytesize
      @broker_max_bytesize = broker_max_bytesize
      @broker_error = broker_error
    end

    def produce(value, **opts)
      raise Kafka::BufferOverflow, "Cannot produce to test, max buffer size (1 messages) reached" unless @buffer.empty?
      raise Kafka::BufferOverflow, "Cannot produce to test, max buffer bytesize reached" if @max_bytesize && value.bytesize >= @max_bytesize
      @buffer << value
    end

    def deliver_messages
      if @broker_max_bytesize && @buffer.any? { |value| value.bytesize > @broker_max_bytesize }
        raise @broker_error, "Message too large for the broker"
      end
      @delivered.concat(@buffer)
      @buffer.clear
    end

    def clear_buffer
      @buffer.clear
    end

    def shutdown
    end
  end

  def test_emit_keeps_the_record_that_hit_buffer_overflow
    d = create_driver
    producer = BufferOverflowProducer.new
    kafka = Object.new
    kafka.define_singleton_method(:producer) { |**opts| producer }
    d.instance.instance_variable_set(:@kafka, kafka)

    es = Fluent::MultiEventStream.new
    es.add(0, {"message" => "first"})
    es.add(0, {"message" => "second"})
    d.instance.emit("test", es, Fluent::NullOutputChain.instance)

    assert_equal ['{"message":"first"}', '{"message":"second"}'], producer.delivered
  end

  def test_emit_skips_the_record_that_does_not_fit_in_the_empty_buffer
    d = create_driver
    producer = BufferOverflowProducer.new(max_bytesize: 100)
    kafka = Object.new
    kafka.define_singleton_method(:producer) { |**opts| producer }
    d.instance.instance_variable_set(:@kafka, kafka)

    es = Fluent::MultiEventStream.new
    es.add(0, {"m" => "a"})
    es.add(0, {"m" => "b" * 200})
    es.add(0, {"m" => "c"})
    assert_nothing_raised do
      d.instance.emit("test", es, Fluent::NullOutputChain.instance)
    end

    assert_equal ['{"m":"a"}', '{"m":"c"}'], producer.delivered
  end

  data("MessageSizeTooLarge" => Kafka::MessageSizeTooLarge,
       "RecordListTooLarge" => Kafka::RecordListTooLarge)
  def test_emit_skips_the_record_that_the_broker_rejects_as_too_large(broker_error)
    d = create_driver
    producer = BufferOverflowProducer.new(broker_max_bytesize: 100, broker_error: broker_error)
    kafka = Object.new
    kafka.define_singleton_method(:producer) { |**opts| producer }
    d.instance.instance_variable_set(:@kafka, kafka)

    es = Fluent::MultiEventStream.new
    es.add(0, {"m" => "a"})
    es.add(0, {"m" => "b" * 200})
    es.add(0, {"m" => "c"})
    assert_nothing_raised do
      d.instance.emit("test", es, Fluent::NullOutputChain.instance)
    end

    assert_equal ['{"m":"a"}', '{"m":"c"}'], producer.delivered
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
      # refresh_client logs the error instead of raising it
      options = capture_kafka_new_options {
        d.instance.refresh_client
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
