require 'rubygems'
require 'bundler'
begin
  Bundler.setup(:default, :development)
rescue Bundler::BundlerError => e
  $stderr.puts e.message
  $stderr.puts "Run `bundle install` to install missing gems"
  exit e.status_code
end
require 'test/unit'
require 'test/unit/rr'
require 'openssl'

$LOAD_PATH.unshift(File.join(File.dirname(__FILE__), '..', 'lib'))
$LOAD_PATH.unshift(File.dirname(__FILE__))
require 'fluent/test'
unless ENV.has_key?('VERBOSE')
  nulllogger = Object.new
  nulllogger.instance_eval {|obj|
    def method_missing(method, *args)
    end
  }
  $log = nulllogger
end

require 'fluent/plugin/out_kafka'
require 'fluent/plugin/out_kafka_buffered'
require 'fluent/plugin/out_kafka2'
require 'fluent/plugin/in_kafka'
require 'fluent/plugin/in_kafka_group'

require "fluent/test/driver/output"
require "fluent/test/driver/filter"
require 'fluent/plugin/out_copy'
require 'fluent/plugin/filter_parser'

class Test::Unit::TestCase
end

module RubyKafkaSSLParamsTestHelper
  # SASL parameters for each Kafka.new call of the ruby-kafka based plugins.
  # Without SASL, the plugins use the same call as for GSSAPI.
  SASL_PARAMS = {
    "no SASL" => {},
    "SASL/PLAIN" => {"username" => "user", "password" => "pass"},
    "SASL/SCRAM" => {"username" => "user", "password" => "pass", "scram_mechanism" => "sha256"},
    "SASL/GSSAPI" => {"principal" => "fluentd@EXAMPLE.COM", "keytab" => "/path/to/keytab"},
  }.freeze
  AWS_MSK_IAM_PARAMS = {
    "AWS MSK IAM" => {"sasl_aws_msk_iam_access_key_id" => "access-key-id",
                      "sasl_aws_msk_iam_secret_key_id" => "secret-key-id",
                      "sasl_aws_msk_iam_aws_region" => "us-east-1"},
  }.freeze

  def create_certificate(common_name, key)
    cert = OpenSSL::X509::Certificate.new
    cert.version = 2
    cert.serial = 1
    cert.subject = cert.issuer = OpenSSL::X509::Name.parse("/CN=#{common_name}")
    cert.public_key = key
    cert.not_before = Time.now
    cert.not_after = Time.now + 3600
    cert.sign(key, OpenSSL::Digest.new('SHA256'))
    cert
  end

  # Writes the SSL files to dir, and returns the SSL parameters for them and the
  # options that the plugins should pass to Kafka.new
  def ssl_params_with_files(dir)
    paths = {}
    %w[ca_cert client_cert client_cert_key].each do |name|
      paths[name] = File.join(dir, "#{name}.pem")
      File.write(paths[name], "#{name} PEM")
    end
    # The plugins read the certificates of the chain with OpenSSL
    chain = create_certificate('intermediate', OpenSSL::PKey::EC.generate('prime256v1')).to_pem
    paths["client_cert_chain"] = File.join(dir, "client_cert_chain.pem")
    File.write(paths["client_cert_chain"], chain)
    params = {
      "ssl_ca_cert" => paths["ca_cert"],
      "ssl_client_cert" => paths["client_cert"],
      "ssl_client_cert_key" => paths["client_cert_key"],
      "ssl_client_cert_key_password" => "key-password",
      "ssl_client_cert_chain" => paths["client_cert_chain"],
      "ssl_ca_certs_from_system" => "true",
      "ssl_verify_hostname" => "false",
    }
    expected = {
      ssl_ca_cert_file_path: [paths["ca_cert"]],
      ssl_client_cert: "client_cert PEM",
      ssl_client_cert_key: "client_cert_key PEM",
      ssl_client_cert_key_password: "key-password",
      ssl_client_cert_chain: chain,
      ssl_ca_certs_from_system: true,
      ssl_verify_hostname: false,
    }
    [params, expected]
  end

  def params_to_conf(params)
    params.map { |key, value| "#{key} #{value}\n" }.join
  end

  # Returns the options given to Kafka.new while the block runs. Kafka.new
  # raises KafkaNewCalled, so that the plugin doesn't connect to the brokers.
  def capture_kafka_new_options
    options = nil
    stub(Kafka).new { |**kwargs|
      options = kwargs
      raise KafkaNewCalled
    }
    yield
    options
  end

  class KafkaNewCalled < StandardError
  end
end

# Real Fluentd routers for the tests of emit_one_by_one_on_unrecoverable_error in the input plugins
module EmitOneByOneTestHelper
  # Like an output that cannot format a record, fails on a stream with the record fail_message
  class StoreOutput < Fluent::Plugin::Output
    Fluent::Plugin.register_output('kafka_input_test_store', self)

    config_param :fail_message, :string, default: nil

    attr_reader :written

    def initialize
      super
      @written = []
    end

    def process(tag, es)
      records = []
      es.each { |_time, record| records << record['message'] }
      raise TypeError, "cannot format" if @fail_message && records.include?(@fail_message)
      @written.concat(records)
    end
  end

  # Returns a router to out_copy and its two stores. The second store fails on a stream with the record "bad".
  def create_copy_router
    copy = Fluent::Plugin::CopyOutput.new
    copy.configure(config_element('ROOT', '', {}, [
      config_element('store', '', {'@type' => 'kafka_input_test_store'}),
      config_element('store', '', {'@type' => 'kafka_input_test_store', 'fail_message' => 'bad'}),
    ]))
    router = Fluent::EventRouter.new(copy, Fluent::Engine.root_agent)
    router.add_rule('**', copy)
    [router, copy.outputs]
  end

  # Like an output that formats the field "time" with Time.at, cannot write a record without that field
  class RecordOutput
    attr_reader :written

    def initialize
      @written = []
    end

    def emit_events(tag, es)
      records = []
      es.each { |_time, record|
        raise TypeError, "can't convert nil into an exact number" if record['time'].nil?
        records << record
      }
      @written.concat(records)
    end
  end

  # Like an output whose buffer is full once, fails the first stream with BufferOverflowError
  class OverflowOnceOutput < RecordOutput
    def emit_events(tag, es)
      unless @overflowed
        @overflowed = true
        raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
      end
      super
    end
  end

  # Like an output whose buffer is full once, after a filter took the field "key" from the first record
  class KeyTakingOverflowOnceOutput < RecordOutput
    def emit_events(tag, es)
      unless @overflowed
        @overflowed = true
        es.each { |_time, record| record.delete('key'); break }
        raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
      end
      super
    end
  end

  # Makes the parser of the input give no record when it parses the message at offset 1 the second time, as on a timeout
  def fail_second_parse_of_second_message(input)
    parser_proc = input.instance_variable_get(:@parser_proc)
    parses = 0
    input.instance_variable_set(:@parser_proc, Proc.new { |msg, &block|
      if msg.offset == 1 && (parses += 1) == 2
        block.call(nil, nil)
      else
        parser_proc.call(msg, &block)
      end
    })
  end

  def keyed_payloads
    (1..3).map { |i| {'id' => i, 'time' => 1700000000 + i}.to_json }
  end

  def keyed_records
    (1..3).map { |i| {'id' => i, 'time' => 1700000000 + i, 'key' => "k#{i}"} }
  end

  # Returns a router to output through filter_parser, which removes the field "log" from the records in place
  def create_parser_filter_router(output)
    filter = Fluent::Test::Driver::Filter.new(Fluent::Plugin::ParserFilter).configure(%[
      key_name log
      reserve_data true
      reserve_time true
      remove_key_name_field true
      <parse>
        @type json
      </parse>
    ]).instance
    router = Fluent::EventRouter.new(output, Fluent::Engine.root_agent)
    router.add_rule('**', filter)
    router.add_rule('**', output)
    router
  end

  # JSON payloads for time_source record. The 3rd one has no field "time", so RecordOutput cannot write it.
  def parser_filter_payloads
    (1..5).map { |i|
      record = {'id' => i, 'log' => {'msg' => "hello #{i}"}.to_json}
      record['time'] = 1700000000 + i unless i == 3
      record.to_json
    }
  end

  def parsed_records_without_the_3rd
    [1, 2, 4, 5].map { |i| {'id' => i, 'time' => 1700000000 + i, 'msg' => "hello #{i}"} }
  end
end

# A custom parser that does what the message says.
class FakeParser < Fluent::Plugin::Parser
  Fluent::Plugin.register_parser('fake', self)

  def parse(text)
    case text
    when 'return'
      {'message' => 'returned'}
    when 'yield and return'
      yield nil, {'message' => 'yielded'}
      {'message' => 'returned'}
    when 'yield twice'
      yield nil, {'message' => 'first'}
      yield nil, {'message' => 'second'}
    when 'check yield value'
      record = {'message' => 'checked'}
      raise 'yield did not return the record' unless (yield nil, record).equal?(record)
    when 'return array'
      [nil, {'message' => 'returned'}]
    when 'yield and raise'
      yield nil, {'message' => 'before error'}
      raise 'broken message'
    when 'no event'
      nil
    end
  end
end
