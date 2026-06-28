package ma.enset.restapi.controller;

import ma.enset.restapi.services.ClickCountService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/clicks")
public class ClickController {

    private final ClickCountService service;

    public ClickController(ClickCountService service) {
        this.service = service;
    }

    @GetMapping("/count")
    public Map<String, String> getCounts() {
        return service.getCounts();
    }
}
