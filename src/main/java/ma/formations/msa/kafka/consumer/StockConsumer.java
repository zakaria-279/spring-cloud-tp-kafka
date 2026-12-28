package ma.formations.msa.kafka.consumer;

import ma.formations.msa.kafka.model.Commande;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Deux consommateurs dans le même groupe : Kafka leur répartit les partitions,
 * donc chaque commande est traitée par un seul des deux.
 */
@Component
public class StockConsumer {

    private static final Logger log = LoggerFactory.getLogger(StockConsumer.class);

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "stock-group")
    public void stock1(ConsumerRecord<String, Commande> message) {
        traiter("STOCK 1", message);
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "stock-group")
    public void stock2(ConsumerRecord<String, Commande> message) {
        traiter("STOCK 2", message);
    }

    private void traiter(String nom, ConsumerRecord<String, Commande> message) {
        Commande commande = message.value();
        log.info("{} {} : {} x {} (partition {}, offset {})", nom, message.key(),
                commande.quantite(), commande.produit(), message.partition(), message.offset());
    }
}
