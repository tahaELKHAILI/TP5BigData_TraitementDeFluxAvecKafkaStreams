import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;

import java.util.Properties;

public class WeatherStreamApp {
    public static void main(String[] args) {

        // Topics list
        String WeatherTopic = "weather-data";
        String AverageTopic = "station-averages";


        // Configuration
        Properties properties = new Properties();
        properties.put("application.id", "kafka-weather-streams-app1.0");
        properties.put("bootstrap.servers", "localhost:9092");
        properties.put("default.key.serde", "org.apache.kafka.common.serialization.Serdes$StringSerde");
        properties.put("default.value.serde", "org.apache.kafka.common.serialization.Serdes$StringSerde");

        properties.put("cache.max.bytes.buffering", "0");

        // Data stream
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String,String> rawWeatherStream  = builder.stream(WeatherTopic);

        KStream<String, String> processedStream = rawWeatherStream
                // 2. Extraire les champs station, temperature et humidity
                .map((key, value) -> {
                    if (value == null) return KeyValue.pair(null, null);

                    try {
                        // Split CSV pattern: "Station1 ,25.3 ,60"
                        String[] parts = value.split(",");
                        if (parts.length < 3) return KeyValue.pair(null, null);

                        String station = parts[0].trim();
                        double tempCelsius = Double.parseDouble(parts[1].trim());
                        double humidity = Double.parseDouble(parts[2].trim());

                        // 3. Conserver uniquement les relevés dont la température est > 30°C
                        if (tempCelsius <= 30.0) {
                            return KeyValue.pair(null, null); // Will be filtered out in the next step
                        }

                        // 4. Convertir la température de Celsius vers Fahrenheit
                        double tempFahrenheit = (tempCelsius * 9.0 / 5.0) + 32.0;

                        // Package fields back into a clean string layout for aggregation or use a custom POJO
                        // Format: "tempFahrenheit,humidity"
                        String extractValues = tempFahrenheit + "," + humidity;

                        // 5. Regrouper les données par station (making station the new Key)
                        return KeyValue.pair(station, extractValues);

                    } catch (Exception e) {
                        return KeyValue.pair(null, null); // Skip corrupt rows safely
                    }
                })
                // Remove records that didn't pass the >30°C filter or were invalid
                .filter((key, value) -> key != null && value != null);


        // 5 & 6. Regrouper par station et calculer les moyennes en utilisant un String comme accumulateur
        KTable<String, String> aggregationTable = processedStream
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .aggregate(
                        // Initializer: "sumTemp,sumHumidity,count"
                        () -> "0.0,0.0,0",

                        // Aggregator: update the values in the string
                        (stationKey, csvValue, currentAccumulator) -> {
                            // Parse current metrics from incoming stream data
                            String[] incoming = csvValue.split(",");
                            double newTempF = Double.parseDouble(incoming[0]);
                            double newHumidity = Double.parseDouble(incoming[1]);

                            // Parse running totals from our string accumulator
                            String[] current = currentAccumulator.split(",");
                            double sumTemp = Double.parseDouble(current[0]) + newTempF;
                            double sumHumidity = Double.parseDouble(current[1]) + newHumidity;
                            long count = Long.parseLong(current[2]) + 1;

                            // Return the updated string layout
                            return sumTemp + "," + sumHumidity + "," + count;
                        },
                        Materialized.with(Serdes.String(), Serdes.String()) // No custom Serde needed!
                );

        // 7. Publier les résultats dans le topic station-averages
        aggregationTable.toStream()
                .mapValues((stationKey, accumulatorString) -> {
                    String[] finalFields = accumulatorString.split(",");
                    double sumTemp = Double.parseDouble(finalFields[0]);
                    double sumHumidity = Double.parseDouble(finalFields[1]);
                    long count = Long.parseLong(finalFields[2]);

                    double avgTempF = sumTemp / count;
                    double avgHumidity = sumHumidity / count;

                    //  MODIFIED LOGIC: This builds your exact requested text format
                    return String.format("%s : Temperature moyenne = %.1f F , Humidite moyenne = %.1f %%",
                            stationKey, avgTempF, avgHumidity);
                })
                .to(AverageTopic, Produced.with(Serdes.String(), Serdes.String()));



        // Démarrer l'application Kafka Streams
        KafkaStreams streams = new KafkaStreams(builder.build(), properties);
        streams.start();
        // Ajouter un hook pour arrêter proprement
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
