package ma.formations.msa.kafka.controller;

import ma.formations.msa.kafka.model.Commande;
import ma.formations.msa.kafka.producer.CommandeProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Répond 202 Accepted sans attendre le traitement par les consommateurs. */
@RestController
@RequestMapping("/commandes")
public class CommandeController {

    private final CommandeProducer producer;

    public CommandeController(CommandeProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<String> creerCommande(@RequestBody Commande commande) {
        producer.envoyer(commande);
        return ResponseEntity.accepted().body("Commande envoyee : " + commande.id());
    }
}
