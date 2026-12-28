package ma.formations.msa.kafka.model;

/** Message publié dans le topic, converti en JSON. */
public record Commande(String id, String produit, Integer quantite) {
}
