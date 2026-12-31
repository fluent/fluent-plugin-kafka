require 'json'
require 'openssl'

begin
  require 'fluent/plugin/output'
rescue LoadError
  # Fluentd before v0.14 has no Fluent::Plugin::Output
end

module Fluent
  module KafkaPluginUtil
    module EmitErrors
      # Errors that Fluentd does not retry when an output fails to flush them.
      # Fetching the records again fails in the same way, so the inputs skip them.
      # Fluentd's own list is merged in, because it differs between versions.
      # The inputs also skip JSON::NestingError, a JSON::ParserError that
      # Fluentd retries on flush. The default out_file formatter raises it on
      # emit for a record that is nested too deeply, and fetching the record
      # again fails in the same way.
      UNRECOVERABLE_ERRORS = (
        [ArgumentError, TypeError, NoMethodError, JSON::GeneratorError, JSON::NestingError] |
        (defined?(Fluent::Plugin::Output::UNRECOVERABLE_ERRORS) ? Fluent::Plugin::Output::UNRECOVERABLE_ERRORS : [])
      ).freeze
    end

    module PartitionSettings
      # -1 is the unassigned partition; the Kafka protocol takes the index as int32
      PARTITION_RANGE = -1..(2**31 - 1)

      def coerce_partition(partition)
        partition = case partition
                    when Integer
                      partition
                    when String
                      Integer(partition, 10)
                    else
                      raise TypeError, "partition must be an Integer or a decimal String, got #{partition.class}"
                    end
        raise RangeError, "partition #{partition} is out of range" unless PARTITION_RANGE.cover?(partition)

        partition
      end

      # A nested field under a value that is not a Hash or an Array is handled
      # as missing, and the record is left as it is. Deleting the field through
      # the accessor would call String#delete on a String value instead.
      # A record that is not a Hash raises TypeError as before, so that the
      # event is skipped.
      def record_value(record, accessor, exclude)
        value = accessor.call(record)
        accessor.delete(record) if exclude
        value
      rescue TypeError
        raise unless record.is_a?(Hash)

        nil
      end
    end

    module BufferCompression
      private

      # Fluentd writes the result of format_stream to the chunk as it is, and
      # decompresses the chunk by the compress parameter of the buffer.
      def compress_for_buffer(data)
        # Fluentd skips an empty result, but a compressed empty stream still has a header
        return data if data.empty?

        case @buffer.respond_to?(:compress) ? @buffer.compress : :text
        when :text
          data
        when :gzip # Fluentd before v1.19 has no type argument
          buffer_compressor.compress(data)
        else
          buffer_compressor.compress(data, type: @buffer.compress)
        end
      end

      def buffer_compressor
        @buffer_compressor ||= Object.new.extend(Fluent::Plugin::Compressable)
      end
    end

    module MessageEncoding
      # ruby-kafka and rdkafka return message values, keys and headers as ASCII-8BIT.
      # json 3.x rejects such a String only when it has non-ASCII bytes.
      # ASCII-only Strings are kept so that msgpack still packs them as bin.
      def as_utf8(str)
        return str unless str.is_a?(String) && str.encoding == Encoding::ASCII_8BIT
        return str if str.ascii_only?

        utf8 = str.dup.force_encoding(Encoding::UTF_8)
        utf8.valid_encoding? ? utf8 : str
      end
    end

    module RecordTime
      # Returns the event time of a record for `time_source record`. Uses
      # @record_time_key and @time_parser of the input. parsed_time is the time
      # that a custom parser yielded for the record, or nil.
      def time_from_record(record, parsed_time)
        unless record.has_key?(@record_time_key)
          # The custom parser may have removed the time field from the record,
          # so use the time it parsed. Otherwise, use the current time, as
          # Fluentd parsers do when the time field is missing.
          return parsed_time || Fluent::Engine.now
        end

        value = record[@record_time_key]
        return @time_parser.parse(value.to_s) if @time_parser
        # Fluentd v0.12 has no EventTime, and takes the value as it is
        return value unless defined?(Fluent::EventTime)

        case value
        when Fluent::EventTime
          value
        when Integer, Float
          # Same as `time_type float` of Fluentd parsers
          (@numeric_time_parser ||= Fluent::NumericTimeParser.new(:float)).parse(value)
        else
          # A custom parser with keep_time_key true leaves the time field in the
          # record as text, so use the time it parsed.
          return parsed_time if parsed_time

          raise Fluent::TimeParser::TimeParseError, "#{@record_time_key.inspect} must be a number unless time_format is set, but got #{value.inspect}"
        end
      end
    end

    module AwsIamSettings
      def self.included(klass)
        klass.instance_eval do
          config_param :sasl_aws_msk_iam_access_key_id, :string, :default => nil, secret: true,
                       desc: "AWS access key Id for IAM authentication to MSK."
          config_param :sasl_aws_msk_iam_secret_key_id, :string, :default => nil, secret: true,
                       desc: "AWS access key secret for IAM authentication to MSK."
          config_param :sasl_aws_msk_iam_aws_region, :string, :default => nil,
                       desc: "AWS region for IAM authentication to MSK."
        end
      end
    end

    module SSLSettings
      def self.included(klass)
        klass.instance_eval {
          # https://github.com/zendesk/ruby-kafka#encryption-and-authentication-using-ssl
          config_param :ssl_ca_cert, :array, :value_type => :string, :default => nil,
                       :desc => "a PEM encoded CA cert to use with and SSL connection."
          config_param :ssl_client_cert, :string, :default => nil,
                       :desc => "a PEM encoded client cert to use with and SSL connection. Must be used in combination with ssl_client_cert_key."
          config_param :ssl_client_cert_key, :string, :default => nil,
                       :desc => "a PEM encoded client cert key to use with and SSL connection. Must be used in combination with ssl_client_cert."
          config_param :ssl_client_cert_key_password, :string, :default => nil, secret: true,
                       :desc => "a PEM encoded client cert key password to use with SSL connection."
          config_param :ssl_client_cert_chain, :string, :default => nil,
                       :desc => "an extra PEM encoded cert to use with and SSL connection."
          config_param :ssl_ca_certs_from_system, :bool, :default => false,
                       :desc => "this configures the store to look up CA certificates from the system default certificate store on an as needed basis. The location of the store can usually be determined by: OpenSSL::X509::DEFAULT_CERT_FILE."
          config_param :ssl_verify_hostname, :bool, :default => true,
                       :desc => "this configures whether hostname of certificate should be verified or not."
        }
      end

      DummyFormatter = Object.new

      def configure(conf)
        super

        if @ssl_client_cert && !@ssl_client_cert_key
          raise Fluent::ConfigError, "ssl_client_cert is set but ssl_client_cert_key is not. Please provide both."
        elsif !@ssl_client_cert && @ssl_client_cert_key
          raise Fluent::ConfigError, "ssl_client_cert_key is set but ssl_client_cert is not. Please provide both."
        elsif @ssl_client_cert_chain && !@ssl_client_cert
          raise Fluent::ConfigError, "ssl_client_cert_chain is set but ssl_client_cert is not. Please provide cert, key and chain."
        elsif @ssl_client_cert_key_password && !@ssl_client_cert_key
          raise Fluent::ConfigError, "ssl_client_cert_key_password is set but ssl_client_cert_key is not. Please provide both."
        end
      end

      def start
        super

        # This is bad point here but easy to fix for all kafka plugins
        unless log.respond_to?(:formatter)
          def log.formatter
            Fluent::KafkaPluginUtil::SSLSettings::DummyFormatter
          end
        end
      end

      def read_ssl_file(path)
        return nil if path.nil? || path.respond_to?(:strip) && path.strip.empty?

        if path.is_a?(Array)
          path.map { |fp| File.read(fp) }
        else
          File.read(path)
        end
      end

      # SSL options of Kafka.new for the ruby-kafka based plugins
      def ruby_kafka_ssl_params
        {
          ssl_ca_cert_file_path: @ssl_ca_cert,
          ssl_client_cert: read_ssl_file(@ssl_client_cert),
          ssl_client_cert_key: read_ssl_file(@ssl_client_cert_key),
          ssl_client_cert_key_password: @ssl_client_cert_key_password,
          ssl_client_cert_chain: ruby_kafka_ssl_client_cert_chain,
          ssl_ca_certs_from_system: @ssl_ca_certs_from_system,
          ssl_verify_hostname: @ssl_verify_hostname,
        }
      end

      # ruby-kafka splits the chain at each "\n-----END CERTIFICATE-----\n" and
      # reads only the first certificate of each piece. So it drops certificates
      # from files that OpenSSL reads, such as a file with CRLF line endings, or
      # with the old "X509 CERTIFICATE" label on a certificate that is not the
      # last one. Read the certificates with OpenSSL, and pass them in the PEM
      # format that ruby-kafka splits correctly. OpenSSL skips anything else in
      # the file, such as blank lines or a private key. The chain is handled as
      # bytes, because text that is invalid in Encoding.default_external would
      # make the substitution below raise.
      def ruby_kafka_ssl_client_cert_chain
        chain = read_ssl_file(@ssl_client_cert_chain)&.b
        # An empty file adds no certificate, as before
        return chain if chain.nil? || chain.empty?

        # OpenSSL skips a certificate with the TRUSTED CERTIFICATE label in a
        # chain. With the CERTIFICATE label, it reads the certificate and ignores
        # the trust settings after it.
        chain = chain.gsub(/^(\xEF\xBB\xBF)?-----(BEGIN|END) TRUSTED CERTIFICATE-----/n, '\1-----\2 CERTIFICATE-----')

        OpenSSL::X509::Certificate.load(chain).map(&:to_pem).join
      end

      def pickup_ssl_endpoint(node)
        ssl_endpoint = node['endpoints'].find {|e| e.start_with?('SSL')}
        raise 'no SSL endpoint found on Zookeeper' unless ssl_endpoint
        return [URI.parse(ssl_endpoint).host, URI.parse(ssl_endpoint).port].join(':')
      end
    end

    module SaslSettings
      def self.included(klass)
        klass.instance_eval {
          config_param :principal, :string, :default => nil,
                       :desc => "a Kerberos principal to use with SASL authentication (GSSAPI)."
          config_param :keytab, :string, :default => nil,
                       :desc => "a filepath to Kerberos keytab. Must be used with principal."
          config_param :username, :string, :default => nil,
                       :desc => "a username when using PLAIN/SCRAM SASL authentication"
          config_param :password, :string, :default => nil, secret: true,
                       :desc => "a password when using PLAIN/SCRAM SASL authentication"
          config_param :scram_mechanism, :enum, :list => [:sha256, :sha512], :default => nil,
                       :desc => "if set, use SCRAM authentication with specified mechanism. When unset, default to PLAIN authentication"
        }
      end

      def configure(conf)
        super

        @scram_mechanism = @scram_mechanism.to_s if @scram_mechanism
      end
    end

    module RdkafkaSecuritySettings
      SCRAM_MECHANISMS = {
        "sha256" => "SCRAM-SHA-256",
        "sha512" => "SCRAM-SHA-512",
      }.freeze

      def self.included(klass)
        klass.instance_eval {
          config_param :service_name, :string, :default => nil, :desc => 'Used for sasl.kerberos.service.name'
          config_param :sasl_over_ssl, :bool, :default => true,
                       :desc => 'When true, SASL authentication requires an SSL connection'
        }
      end

      def rdkafka_security_config
        config = {}

        if (@ssl_ca_cert && @ssl_ca_cert[0]) || @ssl_ca_certs_from_system || @ssl_client_cert || @ssl_client_cert_key
          ssl = true
          config[:"ssl.ca.location"] = @ssl_ca_cert[0] if @ssl_ca_cert && @ssl_ca_cert[0]
          config[:"ssl.certificate.location"] = @ssl_client_cert if @ssl_client_cert
          config[:"ssl.key.location"] = @ssl_client_cert_key if @ssl_client_cert_key
          config[:"ssl.key.password"] = @ssl_client_cert_key_password if @ssl_client_cert_key_password
          config[:"ssl.endpoint.identification.algorithm"] = @ssl_verify_hostname ? "https" : "none"
          config[:"enable.ssl.certificate.verification"] = true
        end

        if @principal
          sasl = true
          config[:"sasl.mechanisms"] = "GSSAPI"
          config[:"sasl.kerberos.principal"] = @principal
          config[:"sasl.kerberos.service.name"] = @service_name if @service_name
          config[:"sasl.kerberos.keytab"] = @keytab if @keytab
        end

        if @username && @password
          sasl = true
          config[:"sasl.mechanisms"] = SCRAM_MECHANISMS.fetch(@scram_mechanism, 'PLAIN')
        elsif @scram_mechanism
          log.warn "scram_mechanism is ignored because username and password are not set"
        end

        if ssl && sasl
          security_protocol = "SASL_SSL"
        elsif ssl && !sasl
          security_protocol = "SSL"
        elsif !ssl && sasl
          security_protocol = "SASL_PLAINTEXT"
        else
          security_protocol = "PLAINTEXT"
        end
        config[:"security.protocol"] = security_protocol

        config[:"sasl.username"] = @username if @username
        config[:"sasl.password"] = @password if @password

        config
      end

      def validate_sasl_over_ssl(config)
        if @sasl_over_ssl && config[:"sasl.password"] && config[:"security.protocol"].to_s.upcase == "SASL_PLAINTEXT"
          raise Fluent::ConfigError, "SASL authentication requires that SSL is configured. Set 'sasl_over_ssl false' to send SASL credentials over a plaintext connection"
        end
      end
    end
  end
end
