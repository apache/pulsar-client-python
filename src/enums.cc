/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
#include "utils.h"
#include <pulsar/CompressionType.h>
#include <pulsar/ConsumerConfiguration.h>
#include <pulsar/ConsumerCryptoFailureAction.h>
#include <pulsar/ProducerConfiguration.h>
#include <pulsar/KeySharedPolicy.h>
#include <pulsar/Result.h>
#include <pybind11/pybind11.h>
#include <string>

using namespace pulsar;
namespace py = pybind11;

void export_enums(py::module_& m) {
    using namespace py;

    enum_<KeySharedMode>(m, "KeySharedMode")
        .value("AutoSplit", AUTO_SPLIT)
        .value("Sticky", STICKY);

    enum_<ProducerConfiguration::PartitionsRoutingMode>(m, "PartitionsRoutingMode")
        .value("UseSinglePartition", ProducerConfiguration::UseSinglePartition)
        .value("RoundRobinDistribution", ProducerConfiguration::RoundRobinDistribution)
        .value("CustomPartition", ProducerConfiguration::CustomPartition);

    enum_<CompressionType>(m, "CompressionType")
        .value("NONE", CompressionNone)  // Don't use 'None' since it's a keyword in py3
        .value("LZ4", CompressionLZ4)
        .value("ZLib", CompressionZLib)
        .value("ZSTD", CompressionZSTD)
        .value("SNAPPY", CompressionSNAPPY);

    enum_<ConsumerType>(m, "ConsumerType")
        .value("Exclusive", ConsumerExclusive)
        .value("Shared", ConsumerShared)
        .value("Failover", ConsumerFailover)
        .value("KeyShared", ConsumerKeyShared);

    {
        py::options options;
        options.disable_enum_members_docstring();
        auto result =
            enum_<Result>(m, "Result", "Collection of return codes")
                .value("Ok", ResultOk, "Operation successful")
                .value("UnknownError", ResultUnknownError, "Unknown error happened on broker")
                .value("InvalidConfiguration", ResultInvalidConfiguration, "Invalid configuration")
                .value("Timeout", ResultTimeout, "Operation timed out")
                .value("LookupError", ResultLookupError, "Broker lookup failed")
                .value("ConnectError", ResultConnectError, "Failed to connect to broker")
                .value("ReadError", ResultReadError, "Failed to read from socket")
                .value("AuthenticationError", ResultAuthenticationError, "Authentication failed on broker")
                .value("AuthorizationError", ResultAuthorizationError,
                       "Client is not authorized to create producer/consumer")
                .value("ErrorGettingAuthenticationData", ResultErrorGettingAuthenticationData,
                       "Client cannot find authentication data")
                .value("BrokerMetadataError", ResultBrokerMetadataError, "Broker failed in updating metadata")
                .value("BrokerPersistenceError", ResultBrokerPersistenceError,
                       "Broker failed to persist entry")
                .value("ChecksumError", ResultChecksumError, "Corrupt message checksum failure")
                .value("ConsumerBusy", ResultConsumerBusy, "Exclusive consumer is already connected")
                .value("NotConnected", ResultNotConnected,
                       "Producer/Consumer is not currently connected to broker")
                .value("AlreadyClosed", ResultAlreadyClosed,
                       "Producer/Consumer is already closed and not accepting any operation")
                .value("InvalidMessage", ResultInvalidMessage, "Error in publishing an already used message")
                .value("ConsumerNotInitialized", ResultConsumerNotInitialized, "Consumer is not initialized")
                .value("ProducerNotInitialized", ResultProducerNotInitialized, "Producer is not initialized")
                .value("ProducerBusy", ResultProducerBusy, "Producer with same name is already connected")
                .value("TooManyLookupRequestException", ResultTooManyLookupRequestException,
                       "Too many concurrent lookup requests")
                .value("InvalidTopicName", ResultInvalidTopicName, "Invalid topic name")
                .value("InvalidUrl", ResultInvalidUrl,
                       "Client initialized with invalid broker URL (VIP URL passed to Client constructor)")
                .value("ServiceUnitNotReady", ResultServiceUnitNotReady,
                       "Service unit unloaded between client lookup and producer/consumer creation")
                .value("OperationNotSupported", ResultOperationNotSupported, "Operation not supported")
                .value("ProducerBlockedQuotaExceededError", ResultProducerBlockedQuotaExceededError,
                       "Producer is blocked because backlog quota exceeded")
                .value("ProducerBlockedQuotaExceededException", ResultProducerBlockedQuotaExceededException,
                       "Producer failed with exception because backlog quota exceeded")
                .value("ProducerQueueIsFull", ResultProducerQueueIsFull, "Producer queue is full")
                .value("MessageTooBig", ResultMessageTooBig,
                       "Trying to send a message exceeding the max size")
                .value("TopicNotFound", ResultTopicNotFound, "Topic not found")
                .value("SubscriptionNotFound", ResultSubscriptionNotFound, "Subscription not found")
                .value("ConsumerNotFound", ResultConsumerNotFound, "Consumer not found")
                .value("UnsupportedVersionError", ResultUnsupportedVersionError,
                       "Error when an older client/version doesn't support a required feature")
                .value("TopicTerminated", ResultTopicTerminated, "Topic was already terminated")
                .value("CryptoError", ResultCryptoError, "Error when crypto operation fails")
                .value("IncompatibleSchema", ResultIncompatibleSchema,
                       "Specified schema is incompatible with the topic's schema")
                .value("ConsumerAssignError", ResultConsumerAssignError,
                       "Error when a new consumer connected but can't assign messages to this consumer")
                .value("CumulativeAcknowledgementNotAllowedError",
                       ResultCumulativeAcknowledgementNotAllowedError,
                       "Not allowed to call cumulative acknowledgement in Shared and Key_Shared "
                       "subscription mode")
                .value("TransactionCoordinatorNotFoundError", ResultTransactionCoordinatorNotFoundError,
                       "Transaction coordinator not found")
                .value("InvalidTxnStatusError", ResultInvalidTxnStatusError,
                       "Invalid transaction status error")
                .value("NotAllowedError", ResultNotAllowedError, "Not allowed")
                .value("TransactionConflict", ResultTransactionConflict, "Transaction ack conflict")
                .value("TransactionNotFound", ResultTransactionNotFound, "Transaction not found")
                .value("ProducerFenced", ResultProducerFenced, "Producer was fenced by broker")
                .value("MemoryBufferIsFull", ResultMemoryBufferIsFull,
                       "Client-wide memory limit has been reached")
                .value("Interrupted", pulsar::ResultInterrupted,
                       "Interrupted while waiting for operation to complete");

        // Materialize __doc__ as a plain str so pydoc/help() displays it and pydoctor parses NumPy
        // Attributes.
        std::string result_doc = "Collection of return codes\n\nAttributes\n----------";
        for (auto kv : py::dict(result.attr("__entries"))) {
            result_doc += "\n";
            result_doc += py::str(kv.first).cast<std::string>();
            auto comment = kv.second[py::int_(1)];
            if (!comment.is_none()) {
                result_doc += "\n    ";
                result_doc += py::str(comment).cast<std::string>();
            }
        }
        result.attr("__doc__") = result_doc;
    }

    enum_<SchemaType>(m, "SchemaType", "Supported schema types")
        .value("NONE", pulsar::NONE)
        .value("STRING", pulsar::STRING)
        .value("INT8", pulsar::INT8)
        .value("INT16", pulsar::INT16)
        .value("INT32", pulsar::INT32)
        .value("INT64", pulsar::INT64)
        .value("FLOAT", pulsar::FLOAT)
        .value("DOUBLE", pulsar::DOUBLE)
        .value("BYTES", pulsar::BYTES)
        .value("JSON", pulsar::JSON)
        .value("PROTOBUF", pulsar::PROTOBUF)
        .value("AVRO", pulsar::AVRO)
        .value("AUTO_CONSUME", pulsar::AUTO_CONSUME)
        .value("AUTO_PUBLISH", pulsar::AUTO_PUBLISH)
        .value("KEY_VALUE", pulsar::KEY_VALUE)
        .value("PROTOBUF_NATIVE", pulsar::PROTOBUF_NATIVE);

    enum_<InitialPosition>(m, "InitialPosition", "Supported initial position")
        .value("Latest", InitialPositionLatest)
        .value("Earliest", InitialPositionEarliest);

    enum_<RegexSubscriptionMode>(m, "RegexSubscriptionMode", "Regex subscription mode")
        .value("PersistentOnly", PersistentOnly)
        .value("NonPersistentOnly", NonPersistentOnly)
        .value("AllTopics", AllTopics);

    enum_<ProducerConfiguration::BatchingType>(m, "BatchingType", "Supported batching types")
        .value("Default", ProducerConfiguration::DefaultBatching)
        .value("KeyBased", ProducerConfiguration::KeyBasedBatching);

    enum_<ProducerConfiguration::ProducerAccessMode>(m, "ProducerAccessMode", "Producer Access Mode")
        .value("Shared", ProducerConfiguration::ProducerAccessMode::Shared)
        .value("Exclusive", ProducerConfiguration::ProducerAccessMode::Exclusive)
        .value("WaitForExclusive", ProducerConfiguration::ProducerAccessMode::WaitForExclusive)
        .value("ExclusiveWithFencing", ProducerConfiguration::ProducerAccessMode::ExclusiveWithFencing);

    enum_<Logger::Level>(m, "LoggerLevel")
        .value("Debug", Logger::LEVEL_DEBUG)
        .value("Info", Logger::LEVEL_INFO)
        .value("Warn", Logger::LEVEL_WARN)
        .value("Error", Logger::LEVEL_ERROR);
    
    enum_<ConsumerCryptoFailureAction>(m, "ConsumerCryptoFailureAction")
        .value("FAIL", ConsumerCryptoFailureAction::FAIL)
        .value("DISCARD", ConsumerCryptoFailureAction::DISCARD)
        .value("CONSUME", ConsumerCryptoFailureAction::CONSUME);

    class_<Error>(m, "Error")
        .def_readonly("error", &Error::result)
        .def_readonly("message", &Error::message);

    class_<TopicRegex>(m, "TopicRegex")
        .def(py::init<const std::string&>(), py::arg("pattern"))
        .def_readonly("pattern", &TopicRegex::pattern);
}
