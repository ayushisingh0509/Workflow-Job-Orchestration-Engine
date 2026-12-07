package com.workflow.engine.common.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration(proxyBeanMethods = false)
@EnableKafka
public class KafkaInfrastructureConfiguration {

    @Bean
    NewTopic taskExecutionRequestsTopic(WorkflowProperties properties) {
        return topic(properties.getTopics().getTaskRequests());
    }

    @Bean
    NewTopic taskExecutionResultsTopic(WorkflowProperties properties) {
        return topic(properties.getTopics().getTaskResults());
    }

    @Bean
    NewTopic workflowLifecycleEventsTopic(WorkflowProperties properties) {
        return topic(properties.getTopics().getWorkflowLifecycle());
    }

    @Bean
    NewTopic taskExecutionRequestsDeadLetterTopic(WorkflowProperties properties) {
        return topic(properties.getTopics().getTaskRequests() + ".DLT");
    }

    @Bean
    NewTopic taskExecutionResultsDeadLetterTopic(WorkflowProperties properties) {
        return topic(properties.getTopics().getTaskResults() + ".DLT");
    }

    @Bean
    NewTopic workflowLifecycleDeadLetterTopic(WorkflowProperties properties) {
        return topic(properties.getTopics().getWorkflowLifecycle() + ".DLT");
    }

    @Bean
    DefaultErrorHandler kafkaDefaultErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        ExponentialBackOff backOff = new ExponentialBackOff(500L, 2.0);
        backOff.setMaxInterval(5000L);
        backOff.setMaxElapsedTime(7500L);
        return new DefaultErrorHandler(recoverer, backOff);
    }

    @Bean(name = "kafkaListenerContainerFactory")
    ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            DefaultErrorHandler kafkaDefaultErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaDefaultErrorHandler);
        return factory;
    }

    private NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(12).replicas(1).build();
    }
}
