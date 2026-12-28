package ma.formations.msa.kafka.producer;

import ma.formations.msa.kafka.model.Commande;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Test unitaire : il n'a pas besoin de Kafka. */
class CommandeProducerTest {

    @Test
    @SuppressWarnings("unchecked")
    void utiliseIdentifiantCommeCle() {
        KafkaTemplate<String, Commande> template = mock(KafkaTemplate.class);
        Commande commande = new Commande("CMD-001", "PC Portable", 2);
        when(template.send("commandes", "CMD-001", commande)).thenReturn(new CompletableFuture<>());

        new CommandeProducer(template, "commandes").envoyer(commande);

        verify(template).send("commandes", "CMD-001", commande);
    }
}
