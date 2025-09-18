topics: 
	docker exec -it kafka1 kafka-topics --create \
  --topic golang-kafka \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --replication-factor 3 \
  --partitions 1

topic-list:
	docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
