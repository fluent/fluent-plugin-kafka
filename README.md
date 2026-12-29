# fluent-plugin-kafka, a plugin for [Fluentd](http://fluentd.org)

[![GitHub Actions Status](https://github.com/fluent/fluent-plugin-kafka/actions/workflows/linux.yml/badge.svg)](https://github.com/fluent/fluent-plugin-kafka/actions/workflows/linux.yml)


A fluentd plugin to both consume and produce data for Apache Kafka.

## Installation

Add this line to your application's Gemfile:

    gem 'fluent-plugin-kafka'

And then execute:

    $ bundle

Or install it yourself as:

    $ gem install fluent-plugin-kafka --no-document

If you want to use zookeeper related parameters, you also need to install zookeeper gem. zookeeper gem includes native extension, so development tools are needed, e.g. ruby-devel, gcc, make and etc.

## Requirements

- Ruby 3.2 or later
- Input plugins work with kafka v0.9 or later
- Output plugins work with kafka v0.8 or later

## Usage

### Common parameters

#### SSL authentication

- ssl_ca_cert
- ssl_client_cert
- ssl_client_cert_key
- ssl_client_cert_key_password
- ssl_client_cert_chain
- ssl_ca_certs_from_system
- ssl_verify_hostname

Set path to SSL related files. See [Encryption and Authentication using SSL](https://github.com/zendesk/ruby-kafka#encryption-and-authentication-using-ssl) for more detail.

`ssl_client_cert_chain` is a PEM file with the certificates to send with `ssl_client_cert`, such as intermediate CA certificates. Only the ruby-kafka based plugins (`kafka`, `kafka_group`, `kafka_buffered` and `kafka2`) use it. The file can have LF or CRLF line endings, and anything other than certificates, such as a private key, is ignored.

`ssl_verify_hostname` (default: `true`) checks that the certificate of each broker matches the host name used to connect to it. Set it to `false` to connect to brokers whose certificates don't list that host name, for example when you connect by IP address. The certificates are still verified against the CA certificates. This parameter does not enable SSL by itself. It takes effect only when SSL is enabled with `ssl_ca_cert`, `ssl_ca_certs_from_system` or `ssl_client_cert`. In that case, the rdkafka based plugins set `ssl.endpoint.identification.algorithm` to `https` or `none` from it. A value set for that key in `rdkafka_options` or `kafka_configs` takes precedence. If you enable SSL only in `rdkafka_options` or `kafka_configs`, this parameter is not used. Set `ssl.endpoint.identification.algorithm` there. Otherwise librdkafka uses its own default, which is `none` before librdkafka 2.0.0.

#### SASL authentication

##### with GSSAPI

- principal
- keytab
- service_name

Set principal and path to keytab for SASL/GSSAPI authentication.

`service_name` is the Kerberos service name of the brokers, and is passed as `sasl.kerberos.service.name` when `principal` is set. Only the rdkafka based plugins (`rdkafka`, `rdkafka2` and `rdkafka_group`) use it. If `service_name` is not set, librdkafka uses `kafka`.

See [Authentication using SASL](https://github.com/zendesk/ruby-kafka#authentication-using-sasl) for more details.

##### with Plain/SCRAM

- username
- password
- scram_mechanism
- sasl_over_ssl

Set username, password, scram_mechanism and sasl_over_ssl for SASL/Plain or Scram authentication.
See [Authentication using SASL](https://github.com/zendesk/ruby-kafka#authentication-using-sasl) for more details.

### Input plugin (@type 'kafka')

Consume events by single consumer.

    <source>
      @type kafka

      brokers <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,..
      topics <listening topics(separate with comma',')>
      format <input text type (text|json|ltsv|msgpack)> :default => json
      message_key <key (Optional, for text format only, default is message)>
      add_offset_in_record <If true, add Kafka topic, partition and offset to parsed records> :default => false
      add_prefix <tag prefix (Optional)>
      add_suffix <tag suffix (Optional)>
      emit_one_by_one_on_unrecoverable_error <If true, emit the records of an event stream that fails with an unrecoverable error one by one, and skip only the ones that fail> :default => false

      # Optionally, you can manage topic offset by using zookeeper
      offset_zookeeper    <zookeer node list (<zookeeper1_host>:<zookeeper1_port>,<zookeeper2_host>:<zookeeper2_port>,..)>
      offset_zk_root_node <offset path in zookeeper> default => '/fluent-plugin-kafka'

      # ruby-kafka consumer options
      max_bytes     (integer) :default => nil (Use default of ruby-kafka)
      max_wait_time (integer) :default => nil (Use default of ruby-kafka)
      min_bytes     (integer) :default => nil (Use default of ruby-kafka)
    </source>

Supports a start of processing from the assigned offset for specific topics.

    <source>
      @type kafka

      brokers <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,..
      format <input text type (text|json|ltsv|msgpack)>
      <topic>
        topic     <listening topic>
        partition <listening partition: default=0>
        offset    <listening start offset: default=-1>
      </topic>
      <topic>
        topic     <listening topic>
        partition <listening partition: default=0>
        offset    <listening start offset: default=-1>
      </topic>
    </source>

See also [ruby-kafka README](https://github.com/zendesk/ruby-kafka#consuming-messages-from-kafka) for more detailed documentation about ruby-kafka.

Consuming topic name is used for event tag. So when the target topic name is `app_event`, the tag is `app_event`. If you want to modify tag, use `add_prefix` or `add_suffix` parameters. With `add_prefix kafka`, the tag is `kafka.app_event`.

With `add_offset_in_record true`, the input adds `kafka_topic`, `kafka_partition` and `kafka_offset` to each parsed record. This also works with parser plugins such as `regexp`. If a message does not match the `regexp` expression, the input skips it and logs a warning.

When emitting records fails with an error that would come back if they were fetched again, such as an output that cannot format a record (`TypeError` or `JSON::GeneratorError`), the plugin skips the records with a warning and moves on. These are the errors that Fluentd does not retry on flush, and `JSON::NestingError`. By default, it skips all the records that were emitted together: the records of the fetched batch, or with `tag_source record`, the records of the batch that have the same tag. With `emit_one_by_one_on_unrecoverable_error true`, it emits these records again one by one, built again from their Kafka messages, and skips only the records that fail, with a warning for each that shows its offset. Some records can then reach an output twice. An output that wrote some of the records before the error, such as a non-buffered output or a store of `copy`, gets them again. If another error, such as a full buffer, stops the plugin while it emits the records one by one, the offset is kept, so the next fetch emits the records before that error again. With `<label @ERROR>`, Fluentd sends the records to that label instead, so nothing is skipped and this parameter has no effect.

### Input plugin (@type 'kafka_group', supports kafka group)

Consume events by kafka consumer group features..

    <source>
      @type kafka_group

      brokers <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,..
      consumer_group <consumer group name, must set>
      topics <listening topics(separate with comma',')>
      format <input text type (text|json|ltsv|msgpack)> :default => json
      message_key <key (Optional, for text format only, default is message)>
      kafka_message_key <key (Optional, If specified, set kafka's message key to this key)>
      add_headers <If true, add kafka's message headers to record>
      add_prefix <tag prefix (Optional)>
      add_suffix <tag suffix (Optional)>
      retry_emit_limit <Wait retry_emit_limit x 1s when BuffereQueueLimitError happens. The default is nil and it means waiting until BufferQueueLimitError is resolved>
      emit_one_by_one_on_unrecoverable_error <If true, emit the records of an event stream that fails with an unrecoverable error one by one, and skip only the ones that fail> :default => false
      use_record_time (Deprecated. Use 'time_source record' instead.) <If true, replace event time with contents of 'time' field of fetched record>
      time_source <source for message timestamp (now|kafka|record)> :default => now
      time_format <string (Optional when use_record_time is used)>
      utc <If true, parse the time field as UTC> :default => false
      timezone <time zone, e.g. +09:00 or Asia/Tokyo (Optional)>

      # ruby-kafka consumer options
      max_bytes               (integer) :default => 1048576
      max_wait_time           (integer) :default => nil (Use default of ruby-kafka)
      min_bytes               (integer) :default => nil (Use default of ruby-kafka)
      offset_commit_interval  (integer) :default => nil (Use default of ruby-kafka)
      offset_commit_threshold (integer) :default => nil (Use default of ruby-kafka)
      fetcher_max_queue_size  (integer) :default => nil (Use default of ruby-kafka)
      refresh_topic_interval  (integer) :default => nil (Use default of ruby-kafka)
      start_from_beginning    (bool)    :default => true
    </source>

See also [ruby-kafka README](https://github.com/zendesk/ruby-kafka#consuming-messages-from-kafka) for more detailed documentation about ruby-kafka options.

With `time_source record` (or the deprecated `use_record_time true`), the event time is read from the `record_time_key` field, `time` by default. With `time_format`, the field is parsed with it. Without `time_format`, the field must be a number of seconds since the epoch, such as `1700000000` or `1700000000.5`. A record without the field gets the current time. A record whose field cannot be used, such as a string without `time_format` or `null`, is skipped with a warning. If a Fluentd parser set by `format`, such as `regexp`, parses the time from the message, that time is used for a record without the field, and for a field that is not a number when `time_format` is not set, such as the text that `keep_time_key true` keeps.

`utc` and `timezone` control record time parsing when `time_source record` (or the deprecated `use_record_time true`) and `time_format` are set. `timezone` takes precedence over `utc`. A time zone parsed with `%z` or `%Z` takes precedence over both. A literal `Z` in `time_format` is not a time zone directive.

`topics` supports regex pattern since v0.13.1. If you want to use regex pattern, use `/pattern/` like `/foo.*/`.

Consuming topic name is used for event tag. So when the target topic name is `app_event`, the tag is `app_event`. If you want to modify tag, use `add_prefix` or `add_suffix` parameter. With `add_prefix kafka`, the tag is `kafka.app_event`.

When emitting records fails with an error that would come back if they were fetched again, such as an output that cannot format a record (`TypeError` or `JSON::GeneratorError`), the plugin skips the records with a warning and moves on. These are the errors that Fluentd does not retry on flush, and `JSON::NestingError`. By default, it skips all the records that were emitted together: the records of the fetched batch, or with `tag_source record`, the records of the batch that have the same tag. With `emit_one_by_one_on_unrecoverable_error true`, it emits these records again one by one, built again from their Kafka messages, and skips only the records that fail, with a warning for each that shows its offset. Some records can then reach an output twice. An output that wrote some of the records before the error, such as a non-buffered output or a store of `copy`, gets them again. If another error, such as an output that is down, stops the plugin while it emits the records one by one, the consumer restarts and fetches the batch again, so the records before that error are emitted again. With `<label @ERROR>`, Fluentd sends the records to that label instead, so nothing is skipped and this parameter has no effect.

### Input plugin (@type 'rdkafka_group', supports kafka consumer groups, uses rdkafka-ruby)

:warning: **The in_rdkafka_group consumer was not yet tested under heavy production load. Use it at your own risk!**

With the introduction of the rdkafka-ruby based input plugin we hope to support Kafka brokers above version 2.1 where we saw [compatibility issues](https://github.com/fluent/fluent-plugin-kafka/issues/315) when using the ruby-kafka based @kafka_group input type. The rdkafka-ruby lib wraps the highly performant and production ready librdkafka C lib.

    <source>
      @type rdkafka_group
      topics <listening topics(separate with comma',')>
      format <input text type (json|ltsv|msgpack|none), required unless a <parse> section is given>
      message_key <key (Optional, for format none only, default is message. With <parse> @type none, set it in the section)>
      kafka_message_key <key (Optional, If specified, set kafka's message key to this key)>
      add_headers <If true, add kafka's message headers to record>
      add_prefix <tag prefix (Optional)>
      add_suffix <tag suffix (Optional)>
      retry_emit_limit <Wait retry_emit_limit x 1s when BuffereQueueLimitError happens. The default is nil and it means waiting until BufferQueueLimitError is resolved>
      emit_one_by_one_on_unrecoverable_error <If true, emit the records of an event stream that fails with an unrecoverable error one by one, and skip only the ones that fail> :default => false
      use_record_time (Deprecated. Use 'time_source record' instead.) <If true, replace event time with contents of 'time' field of fetched record>
      time_source <source for message timestamp (now|kafka|record)> :default => now
      time_format <string (Optional when use_record_time is used)>
      utc <If true, parse the time field as UTC> :default => false
      timezone <time zone, e.g. +09:00 or Asia/Tokyo (Optional)>
      tag_source <source for the event tag (topic|record)> :default => topic
      record_tag_key <tag field when tag_source is record> :default => tag

      # The SSL and SASL parameters in "Common parameters" are mapped to librdkafka
      # properties. Keys given in kafka_configs take precedence over the mapped values.
      # ssl_ca_cert uses only its first entry, and ssl_client_cert_chain is not mapped.
      # When true, SASL authentication requires an SSL connection
      sasl_over_ssl (bool) :default => true

      # kafka consumer options
      max_wait_time_ms 500
      max_batch_size 10000
      kafka_configs {
        "bootstrap.servers": "brokers <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>",
        "group.id": "<consumer group name>"
      }
    </source>

See also [rdkafka-ruby](https://github.com/appsignal/rdkafka-ruby) and [librdkafka](https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md) for more detailed documentation about Kafka consumer options.

Unlike `kafka_group`, this plugin has no `text` format. Use `format none` to put each message into the `message_key` field as a string.

With `time_source record` (or the deprecated `use_record_time true`), the event time is read from the `record_time_key` field, `time` by default. With `time_format`, the field is parsed with it. Without `time_format`, the field must be a number of seconds since the epoch, such as `1700000000` or `1700000000.5`. A record without the field gets the current time. A record whose field cannot be used, such as a string without `time_format` or `null`, is skipped with a warning. If a Fluentd parser set by `format` or `<parse>`, such as `regexp`, parses the time from the message, that time is used for a record without the field, and for a field that is not a number when `time_format` is not set, such as the text that `keep_time_key true` keeps.

`utc` and `timezone` control record time parsing when `time_source record` (or the deprecated `use_record_time true`) and `time_format` are set. `timezone` takes precedence over `utc`. A time zone parsed with `%z` or `%Z` takes precedence over both. A literal `Z` in `time_format` is not a time zone directive.

`topics` supports POSIX Extended Regular Expression pattern (not Ruby regex syntax) since v0.19.6. If you want to use regex pattern, use `/pattern/` like `/foo.*/`.

**Note**: A caret (`^`) is automatically added to the beginning of the pattern.

Consuming topic name is used for event tag. So when the target topic name is `app_event`, the tag is `app_event`. If you want to modify tag, use `add_prefix` or `add_suffix` parameter. With `add_prefix kafka`, the tag is `kafka.app_event`.

With `tag_source record`, the value of the `record_tag_key` field in each record is used for event tag instead of the topic name, and `add_prefix` and `add_suffix` are applied to it in the same way. The value must be a string that Kafka would accept as a topic name: 1 to 249 characters of `a-z`, `A-Z`, `0-9`, `.`, `_` and `-`, and not `.` or `..`. Other records, including records that are not a map (for example, a JSON string), are skipped with a warning. Anyone who can write to the topic chooses this tag. To keep these events away from your other `<match>` sections, set `@label @KAFKA` (any label name) in this `<source>`, and put their `<filter>` and `<match>` sections in `<label @KAFKA>`.

When emitting records fails with an error that would come back if they were fetched again, such as an output that cannot format a record (`TypeError` or `JSON::GeneratorError`), the plugin skips the records with a warning and moves on. These are the errors that Fluentd does not retry on flush, and `JSON::NestingError`. By default, it skips all the records that were emitted together: the records of the batch, or with `tag_source record`, the records of the batch that have the same tag. With `emit_one_by_one_on_unrecoverable_error true`, it emits these records again one by one, built again from their Kafka messages, and skips only the records that fail, with a warning for each that shows its partition and offset. Some records can then reach an output twice. An output that wrote some of the records before the error, such as a non-buffered output or a store of `copy`, gets them again. With `<label @ERROR>`, Fluentd sends the records to that label instead, so nothing is skipped and this parameter has no effect.

### Output plugin

This `kafka2` plugin is for fluentd v1 or later. This plugin uses `ruby-kafka` producer for writing data.
If `ruby-kafka` doesn't fit your kafka environment, check `rdkafka2` plugin instead. This will be `out_kafka` plugin in the future.

    <match app.**>
      @type kafka2

      brokers               <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,.. # Set brokers directly

      # Kafka topic, placerholders are supported. Chunk keys are required in the Buffer section inorder for placeholders
      # to work.
      topic                 (string) :default => nil
      topic_key             (string) :default => 'topic'
      partition_key         (string) :default => 'partition'
      partition_key_key     (string) :default => 'partition_key'
      message_key_key       (string) :default => 'message_key'
      default_topic         (string) :default => nil
      default_partition_key (string) :default => nil
      record_key            (string) :default => nil
      default_message_key   (string) :default => nil
      exclude_topic_key     (bool)   :default => false
      exclude_partition_key (bool)   :default => false
      exclude_partition     (bool)   :default => false
      exclude_message_key   (bool)   :default => false
      get_kafka_client_log  (bool)   :default => false
      headers               (hash)   :default => {}
      headers_from_record   (hash)   :default => {}
      use_event_time        (bool)   :default => false
      use_default_for_unknown_topic (bool) :default => false
      discard_kafka_delivery_failed (bool) :default => false (No discard)
      partitioner_hash_function (enum) (crc32|murmur2) :default => 'crc32'
      share_producer        (bool)   :default => false
      idempotent            (bool)   :default => false

      # If you intend to rely on AWS IAM auth to MSK with long lived credentials
      # https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html
      #
      # For AWS STS support, see status in
      # - https://github.com/zendesk/ruby-kafka/issues/944
      # - https://github.com/zendesk/ruby-kafka/pull/951
      sasl_aws_msk_iam_access_key_id (string) :default => nil
      sasl_aws_msk_iam_secret_key_id (string) :default => nil
      sasl_aws_msk_iam_aws_region    (string) :default => nil

      <format>
        @type (json|ltsv|msgpack|attr:<record name>|<formatter name>) :default => json
      </format>

      # Optional. See https://docs.fluentd.org/v/1.0/configuration/inject-section
      <inject>
        tag_key tag
        time_key time
      </inject>

      # See fluentd document for buffer related parameters: https://docs.fluentd.org/v/1.0/configuration/buffer-section
      # Buffer chunk key should be same with topic_key. If value is not found in the record, default_topic is used.
      <buffer topic>
        flush_interval 10s
      </buffer>

      # ruby-kafka producer options
      idempotent        (bool)    :default => false
      sasl_over_ssl     (bool)    :default => true
      max_send_retries  (integer) :default => 1
      required_acks     (integer) :default => -1
      ack_timeout       (integer) :default => nil (Use default of ruby-kafka)
      compression_codec (string)  :default => nil (No compression. Depends on ruby-kafka: https://github.com/zendesk/ruby-kafka#compression)
      monitoring_list   (array)   :default => []
    </match>

The `<formatter name>` in `<format>` uses fluentd's formatter plugins. See [formatter article](https://docs.fluentd.org/v/1.0/formatter).

**Note:** Java based Kafka client uses `murmur2` as partitioner function by default. If you want to use same partitioning behavior with fluent-plugin-kafka, change it to `murmur2` instead of `crc32`. Note that for using `murmur2` hash partitioner function, you must install `digest-murmurhash` gem.

**Note:** `share_producer true` makes all flush threads use one ruby-kafka producer. This reduces the connections to the brokers. However, the ruby-kafka producer is not thread safe, so the flush threads send chunks one at a time. To send chunks in parallel with `flush_thread_count`, keep `share_producer` false. `rdkafka2` can share its producer without this limit, because librdkafka is thread safe.

ruby-kafka sometimes returns `Kafka::DeliveryFailed` error without good information.
In this case, `get_kafka_client_log` is useful for identifying the error cause.
ruby-kafka's log is routed to fluentd log so you can see ruby-kafka's log in fluentd logs.

Supports following ruby-kafka's producer options.

- max_send_retries - default: 2 - Number of times to retry sending of messages to a leader.
- required_acks - default: -1 - The number of acks required per request. If you need flush performance, set lower value, e.g. 1, 2.
- ack_timeout - default: nil - How long the producer waits for acks. The unit is seconds.
- compression_codec - default: nil - The codec the producer uses to compress messages.
- max_send_limit_bytes - default: nil - Max byte size of one record after formatting. A larger record is dropped with a warning, and the other records in the chunk are sent. For example, if you set 1000000, a record larger than 1000000 bytes is dropped. This does not limit the size of a record batch, so it does not prevent MessageSizeTooLarge by itself. See [FAQ](#why-does-fluentd-fail-with-kafkamessagesizetoolarge-or-msg_size_too_large).
- discard_kafka_delivery_failed - default: false - discard the record where [Kafka::DeliveryFailed](http://www.rubydoc.info/gems/ruby-kafka/Kafka/DeliveryFailed) occurred
- monitoring_list - default: [] - library to be used to monitor. statsd and datadog are supported. statsd requires `statsd-ruby` gem, datadog requires `dogstatsd-ruby` gem, and both require `activesupport` gem.

If you want to know about detail of monitoring, see also https://github.com/zendesk/ruby-kafka#monitoring

**Note:** kafka2 sends records with its own producer, which does not emit ruby-kafka's `produce_message` and `deliver_messages` events. So with `monitoring_list`, the `produce.*`, `buffer.*` and `deliver.*` producer metrics, including `deliver.errors`, are not reported. The `ack.*` producer metrics and the `api.*` connection metrics are reported. statsd sends to `127.0.0.1:8125` by default. The plugin has no parameter for the address, so set it through ruby-kafka's API, such as `Kafka::Statsd.host=` or `Kafka::Datadog.host=`. The monitoring is registered for the whole fluentd process, not per plugin instance, so other ruby-kafka clients in the same process report their metrics too.

See also [Kafka::Client](http://www.rubydoc.info/gems/ruby-kafka/Kafka/Client) for more detailed documentation about ruby-kafka.

This plugin supports compression codec "snappy" also.
Install snappy module before you use snappy compression.

    $ gem install snappy --no-document

snappy gem uses native extension, so you need to install several packages before.
On Ubuntu, need development packages and snappy library.

    $ sudo apt-get install build-essential autoconf automake libtool libsnappy-dev

On CentOS 7 installation is also necessary.

    $ sudo yum install gcc autoconf automake libtool snappy-devel

This plugin supports compression codec "lz4" also.
Install extlz4 module before you use lz4 compression.

    $ gem install extlz4 --no-document

This plugin supports compression codec "zstd" also.
Install zstd-ruby module before you use zstd compression.

    $ gem install zstd-ruby --no-document

#### Load balancing

Messages will be assigned a partition at random as default by ruby-kafka, but messages with the same partition key will always be assigned to the same partition by setting `default_partition_key` in config file.
If key name `partition_key_key` exists in a message, this plugin set the value of partition_key_key as key.

|default_partition_key|partition_key_key| behavior |
| --- | --- | --- |
|Not set|Not exists| All messages are assigned a partition at random |
|Set| Not exists| All messages are assigned to the specific partition |
|Not set| Exists | Messages which have partition_key_key record are assigned to the specific partition, others are assigned a partition at random |
|Set| Exists | Messages which have partition_key_key record are assigned to the specific partition with partition_key_key, others are assigned to the specific partition with default_parition_key |

If key name `message_key_key` exists in a message, this plugin publishes the value of message_key_key to kafka and can be read by consumers. Same message key will be assigned to all messages by setting `default_message_key` in config file. If message_key_key exists and if partition_key_key is not set explicitly, messsage_key_key will be used for partitioning.

In `kafka2`, `message_key_key`, `partition_key_key` and `partition_key` accept the [record_accessor](https://docs.fluentd.org/plugin-helper-overview/api-plugin-helper-record_accessor) syntax, so the keys and the partition can come from a nested field. For example, with `message_key_key $.kubernetes.pod_name`, the record `{"kubernetes": {"pod_name": "app-1"}, "message": "hello"}` is sent with the message key `app-1`. A name that doesn't start with `$.` or `$[` is a top-level field as before, even if it contains a dot. `exclude_message_key`, `exclude_partition_key` and `exclude_partition` remove only the nested field. If the field is not found, including when a value on its path is not a Hash or an Array, the record is handled as if it had no such field, so `default_message_key`, `default_partition_key` or `default_partition` is used.

#### Headers
It is possible to set headers on Kafka messages. This only works for kafka2 and rdkafka2 output plugin.

The format is like key1:value1,key2:value2. For example:

    <match app.**>
      @type kafka2
      [...]
      headers some_header_name:some_header_value
    <match>

You may set header values based on a value of a fluentd record field. For example, imagine a fluentd record like:

    {"source": { "ip": "127.0.0.1" }, "payload": "hello world" }

And the following fluentd config:

    <match app.**>
      @type kafka2
      [...]
      headers_from_record source_ip:$.source.ip
    <match>

The Kafka message will have a header of source_ip=12.7.0.0.1.

The configuration format is jsonpath. It is descibed in https://docs.fluentd.org/plugin-helper-overview/api-plugin-helper-record_accessor

#### Excluding fields
Fields can be excluded from output data. Only works for kafka2 and rdkafka2 output plugin.

Fields must be specified using an array of dot notation `$.`, for example:

    <match app.**>
      @type kafka2
      [...]
      exclude_fields $.source.ip,$.HTTP_FOO
    <match>

This config can be used to remove fields used on another configs.

For example, `$.source.ip` can be extracted with config `headers_from_record` and excluded from message payload.

> Using this config to remove unused fields is discouraged. A [filter plugin](https://docs.fluentd.org/v/0.12/filter) can be used for this purpose.

#### Send only a sub field as a message payload

If `record_key` is provided, the plugin sends only a sub field given by that key.
The configuration format is jsonpath.

e.g. When the following configuration and the incoming record are given:

configuration:

    <match **>
      @type kafka2
      [...]
      record_key '$.data'
    </match>

record:

    {
        "specversion" : "1.0",
        "type" : "com.example.someevent",
        "id" : "C234-1234-1234",
        "time" : "2018-04-05T17:31:00Z",
        "datacontenttype" : "application/json",
        "data" : {
            "appinfoA" : "abc",
            "appinfoB" : 123,
            "appinfoC" : true
        },
        ...
    }

only the `data` field will be serialized by the formatter and sent to Kafka.
The toplevel `data` key will be removed.

### Buffered output plugin

This plugin uses ruby-kafka producer for writing data. This plugin is for v0.12. If you use v1, see `kafka2`.
Support of fluentd v0.12 has ended. `kafka_buffered` will be an alias of `kafka2` and will be removed in the future.

    <match app.**>
      @type kafka_buffered

      # Brokers: you can choose either brokers or zookeeper. If you are not familiar with zookeeper, use brokers parameters.
      brokers             <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,.. # Set brokers directly
      zookeeper           <zookeeper_host>:<zookeeper_port> # Set brokers via Zookeeper
      zookeeper_path      <broker path in zookeeper> :default => /brokers/ids # Set path in zookeeper for kafka

      topic_key             (string) :default => 'topic'
      partition_key         (string) :default => 'partition'
      partition_key_key     (string) :default => 'partition_key'
      message_key_key       (string) :default => 'message_key'
      default_topic         (string) :default => nil
      default_partition_key (string) :default => nil
      default_message_key   (string) :default => nil
      exclude_topic_key     (bool)   :default => false
      exclude_partition_key (bool)   :default => false
      exclude_partition     (bool)   :default => false
      exclude_message_key   (bool)   :default => false
      output_data_type      (json|ltsv|msgpack|attr:<record name>|<formatter name>) :default => json
      output_include_tag    (bool) :default => false
      output_include_time   (bool) :default => false
      exclude_topic_key     (bool) :default => false
      exclude_partition_key (bool) :default => false
      get_kafka_client_log  (bool) :default => false
      use_event_time        (bool) :default => false
      partitioner_hash_function (enum) (crc32|murmur2) :default => 'crc32'

      # See fluentd document for buffer related parameters: https://docs.fluentd.org/v/0.12/buffer

      # ruby-kafka producer options
      idempotent                   (bool)    :default => false
      sasl_over_ssl                (bool)    :default => true
      max_send_retries             (integer) :default => 1
      required_acks                (integer) :default => -1
      ack_timeout                  (integer) :default => nil (Use default of ruby-kafka)
      compression_codec            (string)  :default => nil (No compression. Depends on ruby-kafka: https://github.com/zendesk/ruby-kafka#compression)
      kafka_agg_max_bytes          (integer) :default => 4096
      kafka_agg_max_messages       (integer) :default => nil (No limit)
      max_send_limit_bytes         (integer) :default => nil (No drop)
      discard_kafka_delivery_failed   (bool) :default => false (No discard)
      monitoring_list              (array)   :default => []
    </match>

`kafka_buffered` supports the following `ruby-kafka` parameters:

- max_send_retries - default: 2 - Number of times to retry sending of messages to a leader.
- required_acks - default: -1 - The number of acks required per request. If you need flush performance, set lower value, e.g. 1, 2.
- ack_timeout - default: nil - How long the producer waits for acks. The unit is seconds.
- compression_codec - default: nil - The codec the producer uses to compress messages.
- max_send_limit_bytes - default: nil - Max byte size of one record after formatting. A larger record is dropped with a warning, and the other records in the chunk are sent. For example, if you set 1000000, a record larger than 1000000 bytes is dropped. This does not limit the size of a record batch, so it does not prevent MessageSizeTooLarge by itself. See [FAQ](#why-does-fluentd-fail-with-kafkamessagesizetoolarge-or-msg_size_too_large).
- discard_kafka_delivery_failed - default: false - discard the record where [Kafka::DeliveryFailed](http://www.rubydoc.info/gems/ruby-kafka/Kafka/DeliveryFailed) occurred
- monitoring_list - default: [] - library to be used to monitor. statsd and datadog are supported

`kafka_buffered` has two additional parameters:

- kafka_agg_max_bytes - default: 4096 - Maximum value of total message size to be included in one batch transmission.
- kafka_agg_max_messages - default: nil - Maximum number of messages to include in one batch transmission.

**Note:** Java based Kafka client uses `murmur2` as partitioner function by default. If you want to use same partitioning behavior with fluent-plugin-kafka, change it to `murmur2` instead of `crc32`. Note that for using `murmur2` hash partitioner function, you must install `digest-murmurhash` gem.

### Non-buffered output plugin

This plugin uses ruby-kafka producer for writing data. For performance and reliability concerns, use `kafka_bufferd` output instead. This is mainly for testing.

    <match app.**>
      @type kafka

      # Brokers: you can choose either brokers or zookeeper.
      brokers        <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,.. # Set brokers directly
      zookeeper      <zookeeper_host>:<zookeeper_port> # Set brokers via Zookeeper
      zookeeper_path <broker path in zookeeper> :default => /brokers/ids # Set path in zookeeper for kafka

      default_topic         (string) :default => nil
      default_partition_key (string) :default => nil
      default_message_key   (string) :default => nil
      output_data_type      (json|ltsv|msgpack|attr:<record name>|<formatter name>) :default => json
      output_include_tag    (bool) :default => false
      output_include_time   (bool) :default => false
      exclude_topic_key     (bool) :default => false
      exclude_partition_key (bool) :default => false
      partitioner_hash_function (enum) (crc32|murmur2) :default => 'crc32'

      # ruby-kafka producer options
      max_send_retries    (integer) :default => 1
      required_acks       (integer) :default => -1
      ack_timeout         (integer) :default => nil (Use default of ruby-kafka)
      compression_codec   (string)  :default => nil (No compression. Depends on ruby-kafka: https://github.com/zendesk/ruby-kafka#compression)
      max_buffer_size     (integer) :default => nil (Use default of ruby-kafka)
      max_buffer_bytesize (integer) :default => nil (Use default of ruby-kafka)
    </match>

This plugin also supports ruby-kafka related parameters. See Buffered output plugin section.

**Note:** Java based Kafka client uses `murmur2` as partitioner function by default. If you want to use same partitioning behavior with fluent-plugin-kafka, change it to `murmur2` instead of `crc32`. Note that for using `murmur2` hash partitioner function, you must install `digest-murmurhash` gem.

### rdkafka based output plugin

This plugin uses `rdkafka` instead of `ruby-kafka` for kafka client.
You need to install rdkafka gem 0.12.0 or later.

    # rdkafka is C extension library. Need to install development tools like ruby-devel, gcc and etc
    $ gem install rdkafka --no-document

`rdkafka2` is for fluentd v1.0 or later.

    <match app.**>
      @type rdkafka2

      brokers <broker1_host>:<broker1_port>,<broker2_host>:<broker2_port>,.. # Set brokers directly

      # Kafka topic, placeholders are supported. Chunk keys are required in the Buffer section in order for placeholders
      # to work.
      topic                 (string) :default => nil
      topic_key             (string) :default => 'topic'
      default_topic         (string) :default => nil
      partition_key         (string) :default => 'partition'
      message_key_key       (string) :default => 'message_key'
      use_default_for_unknown_topic           (bool) :default => false
      use_default_for_unknown_partition_error (bool) :default => false
      default_partition     (integer) :default => nil
      default_message_key   (string) :default => nil
      exclude_topic_key     (bool) :default => false
      exclude_partition     (bool) :default => false
      exclude_message_key   (bool) :default => false
      discard_kafka_delivery_failed (bool) :default => false (No discard)
      discard_kafka_delivery_failed_regex (regexp) :default => nil (No discard)
      use_event_time        (bool) :default => false
      # When true, SASL authentication requires an SSL connection
      sasl_over_ssl         (bool) :default => true

      # same with kafka2
      headers               (hash) :default => {}
      headers_from_record   (hash) :default => {}
      record_key            (string) :default => nil

      <format>
        @type (json|ltsv|msgpack|attr:<record name>|<formatter name>) :default => json
      </format>

      # Optional. See https://docs.fluentd.org/v/1.0/configuration/inject-section
      <inject>
        tag_key tag
        time_key time
      </inject>

      # See fluentd document for buffer section parameters: https://docs.fluentd.org/v/1.0/configuration/buffer-section
      # Buffer chunk key should be same with topic_key. If value is not found in the record, default_topic is used.
      <buffer topic>
        flush_interval 10s
      </buffer>

      # You can set any rdkafka configuration via this parameter: https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md
      rdkafka_options {
        "log_level" : 7
      }

      # rdkafka2 specific parameters

      # share kafka producer between flush threads. This is mainly for reducing kafka operations like kerberos
      share_producer (bool) :default => false
      # Timeout for polling message wait. If 0, no wait.
      rdkafka_delivery_handle_poll_timeout (integer) :default => 30
      # Max byte size of one record after formatting. Larger records are dropped.
      # This does not limit the size of a record batch. Default is no limit
      max_send_limit_bytes (integer) :default => nil
      # The maximum number of enqueueing bytes per second. It can reduce the
      # load of both Fluentd and Kafka when excessive messages are attempted
      # to send. Default is no limit.
      max_enqueue_bytes_per_second (integer) :default => nil
      unrecoverable_error_codes (array) :default => ["topic_authorization_failed", "msg_size_too_large"]

    </match>

`rdkafka2` doesn't support the `partition_key_key`, `default_partition_key` and `exclude_partition_key` parameters of `kafka2`. librdkafka chooses the partition from the message key instead, so records with the same non-empty message key (`message_key_key` or `default_message_key`) go to the same partition. To change how the key is hashed, set `partitioner` in `rdkafka_options`. If a record has the field named by `partition_key` (`partition` by default), or `default_partition` is set, the record goes to that partition instead.

As in `kafka2`, `message_key_key` and `partition_key` accept the record_accessor syntax, such as `$.kubernetes.pod_name`, to use a nested field. See [Load balancing](#load-balancing).

`rdkafka2` supports `discard_kafka_delivery_failed_regex` parameter:
- `discard_kafka_delivery_failed_regex` - default: nil - discard the record where the Kafka::DeliveryFailed occurred and the emitted message matches the given regex pattern, such as `/unknown_topic/`. 

`rdkafka2` supports `unrecoverable_error_codes` parameter:
- `unrecoverable_error_codes` - default: `["topic_authorization_failed", "msg_size_too_large"]` - librdkafka error codes to treat as unrecoverable errors. When a listed code is returned, `Fluent::UnrecoverableError` is raised, so Fluentd hands the whole chunk to the secondary output or to the backup directory instead of retrying it until `retry_timeout` expires. Both the produce call and the delivery report are covered, the latter only while `rdkafka_delivery_handle_poll_timeout` is not 0. Set the parameter to an empty value keeping retrying every error, as this plugin did before v0.19.x.
- A code is spelled the way `Rdkafka::RdkafkaError#code` reports it, that is the librdkafka name lowercased with the leading underscore removed, so `RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION` is written as `unknown_partition`. A name that matches no error code is accepted and never matches anything.
- `discard_kafka_delivery_failed` and `discard_kafka_delivery_failed_regex` take precedence over this parameter. The regex is matched against the librdkafka message, such as `Broker: Message size too large (msg_size_too_large)`.

If you use v0.12, use `rdkafka` instead.

With `output_include_time true`, `rdkafka` adds the event time in Unix seconds to the record's `time` field.
Set `time_format` to a `strftime` pattern such as `%Y-%m-%d` to write a string in the Fluentd process's local time zone.
Use `utc true` or `localtime false` for UTC, or set `timezone` to a zone such as `-05:00`.

    <match kafka.**>
      @type rdkafka

      default_topic kafka
      flush_interval 1s
      output_data_type json

      rdkafka_options {
        "log_level" : 7
      }
    </match>

## FAQ

### Why fluent-plugin-kafka can't send data to our kafka cluster?

We got lots of similar questions. Almost cases, this problem happens by version mismatch between ruby-kafka and kafka cluster.
See ruby-kafka README for more details: https://github.com/zendesk/ruby-kafka#compatibility

To avoid the problem, there are 2 approaches:

- Upgrade your kafka cluster to latest version. This is better because recent version is faster and robust.
- Downgrade ruby-kafka/fluent-plugin-kafka to work with your older kafka.

### Why does Fluentd fail with Kafka::MessageSizeTooLarge (or msg_size_too_large)?

Kafka rejects a record batch that is larger than the size limit of the topic. The limit is `max.message.bytes` of the topic if it is set, and `message.max.bytes` of the broker otherwise. The topic value can be larger or smaller than the broker value. Below, "the topic limit" means this value. If one output writes to several topics, use the smallest one.

`kafka2` sends all records of a buffer chunk at once, and the records for the same partition go into one record batch. In the worst case, the whole chunk becomes one record batch. To make the batches smaller, lower `chunk_limit_size` in `<buffer>`.

`chunk_limit_size` is the size of a chunk in the buffer, where records are kept as msgpack. The records sent to Kafka can be larger, because of `<format>`, `<inject>` and the overhead of each Kafka record. Start with about half of the topic limit, and lower it if the error continues. If `<buffer>` has `compress gzip` or `compress zstd`, `chunk_limit_size` limits the compressed size, and a chunk can hold several times more data. In that case, divide it further by the compression ratio of your data. `compression_codec` works the other way. Kafka checks the size of a record batch after compression, so compressed batches leave more room. How much depends on how well your data compresses.

`max_send_limit_bytes` does not make the batch smaller. It checks only the formatted value of each record, and drops the records larger than this setting. The message key, headers and the overhead of the batch are not counted. To drop a single record that Kafka would reject, set it below the topic limit with some room for them.

The following example assumes a topic limit of 1MB.

    <match app.**>
      @type kafka2
      brokers <broker1_host>:<broker1_port>
      default_topic app

      max_send_limit_bytes 1000000

      <format>
        @type json
      </format>

      <buffer topic>
        chunk_limit_size 512k
      </buffer>
    </match>

Fluentd may log `chunk bytes limit exceeds for an emitted event stream`. This warning comes from the Fluentd buffer. It means that one event stream emitted to the output was larger than `chunk_limit_size`, and Fluentd splits it into several chunks. The number in the warning is the size of that event stream in the buffer, not the growth by formatting. If a single record is larger than `chunk_limit_size`, that record cannot be stored, and Fluentd raises `BufferChunkOverflowError`.

`kafka_buffered` splits a chunk into smaller deliveries by `kafka_agg_max_bytes` (default: 4096) and `kafka_agg_max_messages`, so `chunk_limit_size` does not decide its batch size.

`rdkafka2` passes records to librdkafka one by one, and librdkafka builds the record batches within its own `batch.size` and `message.max.bytes`. You can set them in `rdkafka_options`. Keep them below the topic limit. `msg_size_too_large` is in the default of `unrecoverable_error_codes`, so Fluentd does not retry a chunk that hits it.

## Contributing

1. Fork it
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Commit your changes (`git commit -am 'Added some feature'`)
4. Push to the branch (`git push origin my-new-feature`)
5. Create new Pull Request
