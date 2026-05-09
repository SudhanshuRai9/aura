package dev.aura.mediator.web;

import dev.aura.mediator.service.JudgeService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class JudgeController {
    private final JudgeService judge;

    public JudgeController(JudgeService judge) {
        this.judge = judge;
    }

    @PostMapping("/judge")
    public JudgeService.ResolutionResult judge(@RequestBody JudgeService.JudgeRequest request) {
        return judge.judge(request);
    }
}

