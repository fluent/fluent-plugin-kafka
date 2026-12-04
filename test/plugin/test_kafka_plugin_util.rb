require 'helper'
require 'fluent/plugin/kafka_plugin_util'
require 'openssl'
require 'tmpdir'

class KafkaPluginUtilTest < Test::Unit::TestCase

    def self.config_param(name, type, options)
    end
    include Fluent::KafkaPluginUtil::SSLSettings
    include Fluent::KafkaPluginUtil::PartitionSettings
    include Fluent::KafkaPluginUtil::MessageEncoding
    include Fluent::KafkaPluginUtil::RecordTime
    include RubyKafkaSSLParamsTestHelper

    def config_param
    end
    def setup
        Fluent::Test.setup
    end

    data("integer" => [3, 3],
         "decimal string" => ["3", 3],
         "zero padded string" => ["010", 10],
         "unassigned partition" => [-1, -1],
         "max int32" => [2**31 - 1, 2**31 - 1])
    def test_coerce_partition(data)
      given, expected = data
      assert_equal(expected, coerce_partition(given))
    end

    data("non numeric string" => ["not-a-number", ArgumentError],
         "empty string" => ["", ArgumentError],
         "hexadecimal string" => ["0x10", ArgumentError],
         "float string" => ["3.5", ArgumentError],
         "float" => [3.9, TypeError],
         "nil" => [nil, TypeError],
         "negative partition" => [-2, RangeError],
         "too big for int32" => [2**31, RangeError])
    def test_coerce_partition_rejects_invalid_value(data)
      given, expected = data
      assert_raise(expected) do
        coerce_partition(given)
      end
    end

    def test_read_ssl_file_when_nil
      stub(File).read(anything) do |path|
        path
      end
      assert_equal(nil, read_ssl_file(nil))
    end

    def test_read_ssl_file_when_empty_string
      stub(File).read(anything) do |path|
        path
      end
      assert_equal(nil, read_ssl_file(""))
    end

    def test_read_ssl_file_when_non_empty_path
      stub(File).read(anything) do |path|
        path
      end
      assert_equal("path", read_ssl_file("path"))
    end

    def test_read_ssl_file_when_non_empty_array
      stub(File).read(anything) do |path|
        path
      end
      assert_equal(["a","b"], read_ssl_file(["a","b"]))
    end

    data("only certificates" => ->(certs, key) { certs.map(&:to_pem).join },
         "blank line at the end" => ->(certs, key) { certs.map(&:to_pem).join + "\n" },
         "private key after the certificates" => ->(certs, key) { certs.map(&:to_pem).join + key.private_to_pem },
         "private key before the certificates" => ->(certs, key) { key.private_to_pem + certs.map(&:to_pem).join },
         "no newline at the end" => ->(certs, key) { certs.map(&:to_pem).join.chomp },
         "X509 CERTIFICATE label on the first certificate" => ->(certs, key) {
           certs[0].to_pem.gsub("CERTIFICATE", "X509 CERTIFICATE") + certs[1].to_pem
         },
         "X509 CERTIFICATE label on the last certificate" => ->(certs, key) {
           certs[0].to_pem + certs[1].to_pem.gsub("CERTIFICATE", "X509 CERTIFICATE")
         },
         "CRLF line endings" => ->(certs, key) { certs.map(&:to_pem).join.gsub("\n", "\r\n") },
         "CRLF line endings and private key after the certificates" => ->(certs, key) {
           (certs.map(&:to_pem).join + key.private_to_pem).gsub("\n", "\r\n")
         },
         "non-UTF-8 text before the certificates" => ->(certs, key) {
           "Bag Attributes\n    friendlyName: M\xFCller\n".b + certs.map(&:to_pem).join
         })
    def test_ruby_kafka_ssl_params_with_client_cert_chain(build_chain)
      key = OpenSSL::PKey::EC.generate('prime256v1')
      chain = [create_certificate('intermediate1', key), create_certificate('intermediate2', key)]

      Dir.mktmpdir do |dir|
        ssl_context = build_ruby_kafka_ssl_context(dir, key, build_chain.call(chain, key))

        assert_equal(chain.map(&:to_der), ssl_context.extra_chain_cert.map(&:to_der))
      end
    end

    def test_ruby_kafka_ssl_params_with_empty_client_cert_chain
      key = OpenSSL::PKey::EC.generate('prime256v1')

      Dir.mktmpdir do |dir|
        ssl_context = build_ruby_kafka_ssl_context(dir, key, "")

        assert_equal([], ssl_context.extra_chain_cert)
      end
    end

    data("first certificate" => [%w[trusted plain], "\n"],
         "last certificate" => [%w[plain trusted], "\n"],
         "all certificates" => [%w[trusted trusted], "\n"],
         "CRLF line endings" => [%w[trusted plain], "\r\n"],
         "UTF-8 BOM, CRLF line endings" => [%w[bom-trusted plain], "\r\n"],
         "UTF-8 BOM after a TRUSTED certificate" => [%w[plain trusted bom-plain], "\n"])
    def test_ruby_kafka_ssl_params_with_trusted_certificate_in_chain(data)
      forms, newline = data
      omit_if(forms.any? { |form| form.start_with?('bom') } && OpenSSL::OPENSSL_VERSION_NUMBER < 0x30000000,
              'OpenSSL before 3.0 does not read a BEGIN line after a UTF-8 BOM')
      key = OpenSSL::PKey::EC.generate('prime256v1')
      chain = forms.each_index.map { |i| create_certificate("intermediate#{i + 1}", key) }
      # A TRUSTED CERTIFICATE can have trust settings after the certificate
      trust = OpenSSL::ASN1::Sequence([OpenSSL::ASN1::Sequence([OpenSSL::ASN1::ObjectId('clientAuth')])]).to_der
      chain_pem = chain.zip(forms).map { |cert, form|
        pem = if form.end_with?('trusted')
                "-----BEGIN TRUSTED CERTIFICATE-----\n#{[cert.to_der + trust].pack('m')}-----END TRUSTED CERTIFICATE-----\n"
              else
                cert.to_pem
              end
        form.start_with?('bom') ? "\xEF\xBB\xBF".b + pem : pem
      }.join.gsub("\n", newline)

      Dir.mktmpdir do |dir|
        ssl_context = build_ruby_kafka_ssl_context(dir, key, chain_pem)

        assert_equal(chain.map(&:to_der), ssl_context.extra_chain_cert.map(&:to_der))
      end
    end

    # Passes ruby_kafka_ssl_params to ruby-kafka and returns the SSL context it builds
    def build_ruby_kafka_ssl_context(dir, key, chain)
      @ssl_client_cert = File.join(dir, 'client_cert.pem')
      @ssl_client_cert_key = File.join(dir, 'client_cert_key.pem')
      @ssl_client_cert_chain = File.join(dir, 'client_cert_chain.pem')
      @ssl_verify_hostname = true
      File.write(@ssl_client_cert, create_certificate('client', key).to_pem)
      File.write(@ssl_client_cert_key, key.private_to_pem)
      File.binwrite(@ssl_client_cert_chain, chain)

      kafka = Kafka.new(['localhost:9092'], **ruby_kafka_ssl_params)
      kafka.instance_variable_get(:@connection_builder).instance_variable_get(:@ssl_context)
    end

    data("valid UTF-8" => ["あ".b, "あ"],
         "frozen" => ["あ".b.freeze, "あ"],
         "ASCII only" => ["abc".b, "abc".b],
         "invalid UTF-8" => ["\xFF".b, "\xFF".b],
         "already UTF-8" => ["あ", "あ"],
         "nil" => [nil, nil])
    def test_as_utf8(data)
      given, expected = data
      actual = as_utf8(given)
      assert_equal([expected, expected&.encoding], [actual, actual&.encoding])
    end

    def test_as_utf8_keeps_argument
      str = "あ".b
      as_utf8(str)
      assert_equal(Encoding::ASCII_8BIT, str.encoding)
    end

    # The default format of out_file writes each record with JSON.generate
    def test_unrecoverable_errors_include_error_for_deeply_nested_record
      record = (1..101).inject("value") { |value, _| {"nested" => value} }
      assert_raise(*Fluent::KafkaPluginUtil::EmitErrors::UNRECOVERABLE_ERRORS) do
        JSON.generate(record)
      end
    end

    data("Integer" => [1700000000, Fluent::EventTime.new(1700000000)],
         "Float" => [1700000000.5, Fluent::EventTime.new(1700000000, 500_000_000)],
         "EventTime" => [Fluent::EventTime.new(1700000000, 1), Fluent::EventTime.new(1700000000, 1)])
    def test_time_from_record_without_time_format(data)
      value, expected = data
      @record_time_key = 'time'
      time = time_from_record({'time' => value, 'message' => 'record'}, nil)
      assert_equal([Fluent::EventTime, expected.sec, expected.nsec], [time.class, time.sec, time.nsec])
    end

    data("time_format" => '%s',
         "no time_format" => nil)
    def test_time_from_record_uses_current_time_for_missing_time_field(time_format)
      @record_time_key = 'time'
      @time_parser = time_format && Fluent::TimeParser.new(time_format)
      now = Fluent::EventTime.now
      stub(Fluent::Engine).now { now }
      assert_equal(now, time_from_record({'message' => 'no time'}, nil))
    end

    # A custom parser may remove the time field from the record
    def test_time_from_record_uses_parsed_time_for_missing_time_field
      @record_time_key = 'time'
      parsed_time = Fluent::EventTime.new(1700000000)
      assert_equal(parsed_time, time_from_record({'message' => 'record'}, parsed_time))
    end

    # A custom parser with keep_time_key true leaves the time field as text
    def test_time_from_record_uses_parsed_time_for_text_without_time_format
      @record_time_key = 'time'
      parsed_time = Fluent::EventTime.new(1700000000)
      assert_equal(parsed_time, time_from_record({'time' => '1700000000', 'message' => 'record'}, parsed_time))
    end

    def test_time_from_record_parses_time_field_with_time_format
      @record_time_key = 'ts'
      @time_parser = Fluent::TimeParser.new('%Y-%m-%d %H:%M:%S %z')
      assert_equal(Fluent::EventTime.from_time(Time.utc(2020, 11, 11, 7, 58, 58)),
                   time_from_record({'ts' => '2020-11-11 07:58:58 +0000'}, Fluent::EventTime.new(1700000000)))
    end

    data("String" => "1700000000",
         "nil" => nil,
         "true" => true,
         "Hash" => {"sec" => 1700000000})
    def test_time_from_record_rejects_value_that_is_not_a_number_without_time_format(value)
      @record_time_key = 'time'
      assert_raise_message(/"time" must be a number unless time_format is set/) do
        time_from_record({'time' => value, 'message' => 'record'}, nil)
      end
    end

end
