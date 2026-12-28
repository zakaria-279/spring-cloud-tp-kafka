package ma.formations.msa.kafka.consumer;

import ma.formations.msa.kafka.model.Commande;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Groupe séparé : il reçoit toutes les commandes, même celles déjà lues par le stock. */
@Component
public class MailConsumer {

    private static final Logger log = LoggerFactory.getLogger(MailConsumer.class);

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "mail-group")
    public void envoyerMail(ConsumerRecord<String, Commande> message) {
        log.info("MAIL    {} : confirmation pour {} (partition {}, offset {})", message.key(),
                message.value().produit(), message.partition(), message.offset());
    }
}
