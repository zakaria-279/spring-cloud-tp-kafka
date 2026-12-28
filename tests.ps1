# Tests fonctionnels du TP Kafka : Kafka et l'application doivent tourner.
$ErrorActionPreference = "Stop"
$api = "http://localhost:8082/commandes"
$broker = "localhost:9094"

function Envoyer-Commande($id, $produit, $quantite) {
    $json = @{ id = $id; produit = $produit; quantite = $quantite } | ConvertTo-Json -Compress
    Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $json
}

function Pause-Capture($texte) {
    Write-Host "CAPTURE : $texte" -ForegroundColor Yellow
    Read-Host "Appuie sur Entree pour continuer" | Out-Null
    Clear-Host
}

Clear-Host
Write-Host "1. Topic : 3 partitions" -ForegroundColor Cyan
docker exec tp-kafka kafka-topics --bootstrap-server $broker --describe --topic commandes
Pause-Capture "ce terminal -> screens\01-topic.png"

Write-Host "2. Publish/subscribe : une commande, deux groupes" -ForegroundColor Cyan
Envoyer-Commande "CMD-001" "PC Portable" 2
Pause-Capture "console Run (ENVOI, STOCK et MAIL) -> screens\02-publish-subscribe.png"

Write-Host "3. Repartition : 9 commandes entre STOCK 1 et STOCK 2" -ForegroundColor Cyan
101..109 | ForEach-Object { Envoyer-Commande "CMD-$_" "Produit$_" 1 }
Pause-Capture "console Run (STOCK 1 et STOCK 2) -> screens\03-load-balancing.png"

Write-Host "4. Cle : 3 messages avec la meme cle" -ForegroundColor Cyan
1..3 | ForEach-Object { Envoyer-Commande "CMD-200" "Etape$_" $_ }
Pause-Capture "console Run (CMD-200, toujours la meme partition) -> screens\04-cle-partition.png"

Write-Host "5. Groupes et offsets" -ForegroundColor Cyan
docker exec tp-kafka kafka-consumer-groups --bootstrap-server $broker --describe --group stock-group --group mail-group
Pause-Capture "ce terminal (LAG = 0) -> screens\05-groupes-offsets.png"

Write-Host "6. Retention : les messages deja lus sont toujours dans Kafka" -ForegroundColor Cyan
docker exec tp-kafka kafka-console-consumer --bootstrap-server $broker --topic commandes --from-beginning --max-messages 13 --property print.key=true --property print.partition=true
Pause-Capture "ce terminal -> screens\06-retention.png"

Write-Host "Tests termines." -ForegroundColor Green
