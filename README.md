Wymagania wstępne:
Zainstalowany Git oraz Docker Desktop (włączony — zielona ikonka silnika w lewym dolnym rogu, tryb Linux containers). Upewnij się, że żadne inne kontenery nie zajmują portów 8080, 8081, 9000, 9001, 9092.

Krok 1. Pobranie projektu:

git clone <(https://github.com/DawidMartyniuk/BigData.git)>
cd ubisoft-bigdata

Krok 2. Uruchomienie całej infrastruktury (Kafka, Kafka UI, RustFS, Spark, Producent, Konsument):

docker compose up -d --build

Weryfikacja: Pierwsze budowanie potrwa ok. 2–3 minuty. Po zakończeniu wpisz docker ps — powinno działać 6 kontenerów (kafka, kafka-ui, rustfs, steam-producer, bronze-consumer, spark-master, spark-worker — łącznie 7 usług ciągłych). Odczekaj ok. 60 sekund, aż dane spłyną do RustFS (można podejrzeć przez docker compose logs --tail=15 bronze-consumer — szukaj wpisów Zapisano do Bronze).

Krok 3. Uruchomienie przetwarzania Apache Spark (Bronze $\rightarrow$ Silver $\rightarrow$ Gold):

docker exec -it ubisoft-spark-master /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 768m /opt/spark/jobs/medallion_etl.py

Weryfikacja: W konsoli wyświetli się tabela TOP 10 gier Ubisoftu (LIVE vs historia i zniżki) oraz komunikat [OK] Cały pipeline Bronze -> Silver -> Gold zakończony.

Krok 4. Test efektywności partycjonowania (wynik do slajdu o pkt 3.5):

docker exec -it ubisoft-spark-master /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 512m /opt/spark/jobs/benchmark_partitioning.py

Weryfikacja: W terminalu wypisze się redukcja liczby skanowanych plików Parquet w % oraz plan fizyczny z sekcją PartitionFilters.

Krok 5. Wygenerowanie wykresów PNG i raportu ze statystykami:

docker compose --profile analytics run --rm --build analytics

Weryfikacja: W folderze ubisoft-bigdata\reports\ pojawią się pliki 01_...png – 06_...png, raport_statystyki.md oraz tabele .csv.

Panele podglądu (do zrzutów ekranu):

Kafka UI: http://localhost:8080
Spark Master UI: http://localhost:8081
RustFS (magazyn S3): http://localhost:9001 (login: ubisoftadmin, hasło: ubisoftsecret123)

Zatrzymanie po zakończeniu pracy:

docker compose stop
