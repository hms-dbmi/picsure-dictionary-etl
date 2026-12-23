package edu.harvard.dbmi.avillach.dictionaryetl.consent;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class ConsentControllerTest {

    @Mock
    private ConsentService consentService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new ConsentController(consentService)).build();
    }

    @Test
    void getAllConsentModels_passesTheOptionalDatasetRef() throws Exception {
        when(consentService.listAllResponse(null)).thenReturn(new ResponseEntity<>(HttpStatus.NO_CONTENT));
        when(consentService.listAllResponse("REF")).thenReturn(new ResponseEntity<>(List.of(consent()), HttpStatus.OK));

        mockMvc.perform(get("/api/consent")).andExpect(status().isNoContent());
        mockMvc.perform(get("/api/consent").param("datasetRef", "REF")).andExpect(status().isOk())
            .andExpect(jsonPath("$[0].consentCode").value("c1"));
    }

    @Test
    void updateConsent_passesEveryParameter() throws Exception {
        when(consentService.updateConsent("REF", "c1", "desc", "authz", 1L, 2L, 3L))
            .thenReturn(new ResponseEntity<>(consent(), HttpStatus.CREATED));

        mockMvc.perform(
            put("/api/consent").param("datasetRef", "REF").param("consentCode", "c1").param("description", "desc").param("authz", "authz")
                .param("participantCount", "1").param("variableCount", "2").param("sampleCount", "3")
        ).andExpect(status().isCreated()).andExpect(jsonPath("$.consentCode").value("c1"));
    }

    @Test
    void updateConsentCsv_passesTheDatasetRefAndBody() throws Exception {
        when(consentService.updateConsentsFromCsv("REF", "csv text")).thenReturn(new ResponseEntity<>("message", HttpStatus.BAD_REQUEST));

        mockMvc.perform(put("/api/consent/csv").param("datasetRef", "REF").content("csv text")).andExpect(status().isBadRequest())
            .andExpect(content().string("message"));
    }

    @Test
    void updateConsentCounts_passesMissingCountsAsEmpty() throws Exception {
        when(consentService.updateConsentCounts("REF", "c1", Optional.empty(), Optional.of(2L), Optional.empty()))
            .thenReturn(new ResponseEntity<>(consent(), HttpStatus.OK));

        mockMvc.perform(put("/api/consent/counts").param("datasetRef", "REF").param("consentCode", "c1").param("variableCount", "2"))
            .andExpect(status().isOk()).andExpect(jsonPath("$.consentCode").value("c1"));
    }

    @Test
    void deleteConsent_passesTheDatasetRefAndConsentCode() throws Exception {
        when(consentService.deleteConsent("REF", "c1")).thenReturn(new ResponseEntity<>(HttpStatus.NO_CONTENT));

        mockMvc.perform(delete("/api/consent").param("consentCode", "c1").param("datasetRef", "REF")).andExpect(status().isNoContent());
    }

    private static ConsentModel consent() {
        return new ConsentModel(7L, "c1", "desc", "authz", 1L, 2L, 3L);
    }
}
