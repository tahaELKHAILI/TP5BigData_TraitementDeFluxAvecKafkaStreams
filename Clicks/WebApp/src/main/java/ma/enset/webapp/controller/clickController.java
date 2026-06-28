package ma.enset.webapp.controller;

import ma.enset.webapp.services.clickProducer;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;

@Controller
public class clickController {

    private final clickProducer clickProducer;

    public clickController(clickProducer clickProducer) {
        this.clickProducer = clickProducer;
    }

    @GetMapping("/")
    public String home(){
        return "index";
    }

    @PostMapping("/click")
    public String click(@RequestParam String userID){
        clickProducer.sendClick(userID);
        return "redirect:/";
    }
}
