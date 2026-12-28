package ma.formations.msa.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    /** Spring crée le topic au démarrage s'il n'existe pas encore. */
    @Bean
    public NewTopic topicCommandes(@Value("${app.kafka.topic}") String nom,
                                   @Value("${app.kafka.partitions}") int partitions) {
        return TopicBuilder.name(nom)
                .partitions(partitions)
                .replicas(1)
                .build();
    }
}
