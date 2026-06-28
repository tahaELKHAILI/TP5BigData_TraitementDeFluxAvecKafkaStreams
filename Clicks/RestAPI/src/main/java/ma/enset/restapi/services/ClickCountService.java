package ma.enset.restapi.services;

import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
public class ClickCountService {

    private final Map<String, String> counts = new HashMap<>();

    public void update(String key, String value) {
        counts.put(key, value);
    }

    public Map<String, String> getCounts() {
        return counts;
    }
}
