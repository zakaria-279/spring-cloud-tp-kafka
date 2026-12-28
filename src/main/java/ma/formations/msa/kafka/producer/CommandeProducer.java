package ma.formations.msa.kafka.producer;

import ma.formations.msa.kafka.model.Commande;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class CommandeProducer {

    private static final Logger log = LoggerFactory.getLogger(CommandeProducer.class);

    private final KafkaTemplate<String, Commande> kafkaTemplate;
    private final String topic;

    public CommandeProducer(KafkaTemplate<String, Commande> kafkaTemplate,
                            @Value("${app.kafka.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    /**
     * L'identifiant sert de clé : les messages d'une même commande vont toujours
     * dans la même partition, donc ils sont lus dans l'ordre.
     */
    public void envoyer(Commande commande) {
        kafkaTemplate.send(topic, commande.id(), commande)
                .whenComplete((resultat, erreur) -> {
                    if (erreur != null) {
                        log.error("Echec de l'envoi de {}", commande.id(), erreur);
                    } else {
                        log.info("ENVOI   {} -> partition {}, offset {}", commande.id(),
                                resultat.getRecordMetadata().partition(),
                                resultat.getRecordMetadata().offset());
                    }
                });
    }
}
