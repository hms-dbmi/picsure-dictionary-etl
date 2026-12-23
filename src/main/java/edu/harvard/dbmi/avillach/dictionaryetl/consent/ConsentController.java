package edu.harvard.dbmi.avillach.dictionaryetl.consent;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Optional;

@CrossOrigin(origins = "http://localhost:8081")
@RestController
@RequestMapping("/api")
public class ConsentController {

    private final ConsentService consentService;

    @Autowired
    public ConsentController(ConsentService consentService) {
        this.consentService = consentService;
    }

    @GetMapping("/consent")
    public ResponseEntity<List<ConsentModel>> getAllConsentModels(@RequestParam(required = false) String datasetRef) {
        return consentService.listAllResponse(datasetRef);
    }

    @PutMapping("/consent")
    public ResponseEntity<ConsentModel> updateConsent(
        @RequestParam String datasetRef, @RequestParam String consentCode, @RequestParam String description, @RequestParam String authz,
        @RequestParam Long participantCount, @RequestParam Long variableCount, @RequestParam Long sampleCount
    ) {
        return consentService.updateConsent(datasetRef, consentCode, description, authz, participantCount, variableCount, sampleCount);
    }

    @PutMapping("/consent/csv")
    public ResponseEntity<Object> updateConsentCsv(@RequestParam String datasetRef, @RequestBody String input) {
        return consentService.updateConsentsFromCsv(datasetRef, input);
    }

    @PutMapping("/consent/counts")
    public ResponseEntity<ConsentModel> updateConsentCounts(
        @RequestParam String datasetRef, @RequestParam String consentCode, @RequestParam Optional<Long> participantCount,
        @RequestParam Optional<Long> variableCount, @RequestParam Optional<Long> sampleCount
    ) {
        return consentService.updateConsentCounts(datasetRef, consentCode, participantCount, variableCount, sampleCount);
    }

    @DeleteMapping("/consent")
    public ResponseEntity<ConsentModel> deleteConsent(@RequestParam String consentCode, @RequestParam String datasetRef) {
        return consentService.deleteConsent(datasetRef, consentCode);
    }
}
