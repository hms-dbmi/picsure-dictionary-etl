package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import edu.harvard.dbmi.avillach.dictionaryetl.consent.ConsentService;
import edu.harvard.dbmi.avillach.dictionaryetl.facet.FacetService;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class DatasetControllerTest {

    private DatasetController controller;

    private MockMvc mockMvc;

    @Mock
    private DatasetService datasetService;

    @Mock
    private DatasetMetadataService datasetMetadataService;

    @Mock
    private DatasetHarmonizationService datasetHarmonizationService;

    @Mock
    private FacetService facetService;

    @Mock
    private ConsentService consentService;

    @BeforeEach
    void setUp() {
        controller =
            new DatasetController(datasetService, datasetMetadataService, datasetHarmonizationService, consentService, facetService);
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    void deleteDataset_whenNoneDeleted_returnsNoContent_andCallsFacetService() {
        String ref = "REF_0";
        when(datasetService.deleteByRef(ref)).thenReturn(0);

        ResponseEntity<String> response = controller.deleteDataset(ref);

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        assertEquals("No dataset found to delete", response.getBody());
        verify(consentService, times(1)).deleteByDatasetRef(ref);
        verify(datasetService, times(1)).deleteByRef(ref);
        verify(facetService, times(1)).deleteByName(ref);
        verifyNoMoreInteractions(datasetService, facetService, consentService);
    }

    @Test
    void deleteDataset_whenDeleted_returnsOk_andCallsFacetService() {
        String ref = "REF_1";
        when(datasetService.deleteByRef(ref)).thenReturn(1);

        ResponseEntity<String> response = controller.deleteDataset(ref);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("Dataset deleted", response.getBody());
        verify(consentService, times(1)).deleteByDatasetRef(ref);
        verify(datasetService, times(1)).deleteByRef(ref);
        verify(facetService, times(1)).deleteByName(ref);
        verifyNoMoreInteractions(datasetService, facetService, consentService);
    }

    @Test
    void getAllDatasetModels_returnsTheServiceResponse() throws Exception {
        when(datasetService.listAllResponse())
            .thenReturn(new ResponseEntity<>(List.of(new DatasetModel("REF", "name", "abv", "desc")), HttpStatus.OK));

        mockMvc.perform(get("/api/dataset")).andExpect(status().isOk()).andExpect(jsonPath("$[0].ref").value("REF"));
    }

    @Test
    void updateDataset_passesEveryParameter() throws Exception {
        when(datasetService.updateDataset("REF", "name", "abv", "desc"))
            .thenReturn(new ResponseEntity<>(new DatasetModel("REF", "name", "abv", "desc"), HttpStatus.CREATED));

        mockMvc.perform(put("/api/dataset").param("datasetRef", "REF").param("fullName", "name").param("abv", "abv").param("desc", "desc"))
            .andExpect(status().isCreated()).andExpect(jsonPath("$.ref").value("REF"));
    }

    @Test
    void updateDatasetsFromCsv_passesTheBody() throws Exception {
        when(datasetMetadataService.updateDatasetsFromCsv("csv text")).thenReturn(new ResponseEntity<>("message", HttpStatus.BAD_REQUEST));

        mockMvc.perform(put("/api/dataset/csv").content("csv text")).andExpect(status().isBadRequest())
            .andExpect(content().string("message"));
    }

    @Test
    void updateDatasetsFromCsv_whenBodyEmpty_returnsBadRequestWithoutCallingTheLoader() throws Exception {
        mockMvc.perform(put("/api/dataset/csv").content("")).andExpect(status().isBadRequest());

        verifyNoInteractions(datasetMetadataService);
    }

    @Test
    void deleteAllDatasets_requiresTheDatasetRef() throws Exception {
        when(datasetService.deleteAllDatasets()).thenReturn(new ResponseEntity<>("All datasets deleted", HttpStatus.OK));

        mockMvc.perform(delete("/api/dataset/all")).andExpect(status().isBadRequest());
        verifyNoInteractions(datasetService);

        mockMvc.perform(delete("/api/dataset/all").param("datasetRef", "REF")).andExpect(status().isOk())
            .andExpect(content().string("All datasets deleted"));
    }

    @Test
    void getAllDatasetMetadataModels_passesTheOptionalDatasetRef() throws Exception {
        when(datasetMetadataService.listAllResponse(Optional.empty())).thenReturn(new ResponseEntity<>(HttpStatus.NO_CONTENT));
        when(datasetMetadataService.listAllResponse(Optional.of("REF")))
            .thenReturn(new ResponseEntity<>(List.of(new DatasetMetadataModel(7L, "key", "value")), HttpStatus.OK));

        mockMvc.perform(get("/api/dataset/metadata")).andExpect(status().isNoContent());
        mockMvc.perform(get("/api/dataset/metadata").param("datasetRef", "REF")).andExpect(status().isOk())
            .andExpect(jsonPath("$[0].key").value("key"));
    }

    @Test
    void updateDatasetMetadata_passesEveryParameter() throws Exception {
        when(datasetMetadataService.updateDatasetMetadata("REF", "key", "value"))
            .thenReturn(new ResponseEntity<>(new DatasetMetadataModel(7L, "key", "value"), HttpStatus.CREATED));

        mockMvc.perform(put("/api/dataset/metadata").param("datasetRef", "REF").param("key", "key").param("values", "value"))
            .andExpect(status().isCreated()).andExpect(jsonPath("$.value").value("value"));
    }

    @Test
    void deleteDatasetMetadata_passesTheDatasetRefAndKey() throws Exception {
        when(datasetMetadataService.deleteDatasetMetadata("REF", "key")).thenReturn(new ResponseEntity<>(HttpStatus.NO_CONTENT));

        mockMvc.perform(delete("/api/dataset/metadata").param("datasetRef", "REF").param("key", "key")).andExpect(status().isNoContent());
    }

    @Test
    void updateDatasetHarmonization_passesTheHarmonizedAndSourceRefs() throws Exception {
        when(datasetHarmonizationService.updateDatasetHarmonization("HARMONIZED", "SOURCE"))
            .thenReturn(new ResponseEntity<>(new DatasetHarmonizationModel(1L, 2L), HttpStatus.CREATED));

        mockMvc.perform(put("/api/dataset/harmonization").param("harmonizedDatasetRef", "HARMONIZED").param("sourceDatasetRef", "SOURCE"))
            .andExpect(status().isCreated()).andExpect(jsonPath("$.harmonizedDatasetId").value(1))
            .andExpect(jsonPath("$.sourceDatasetId").value(2));
    }

    @Test
    void deleteDatasetHarmonization_passesTheHarmonizedAndSourceRefs() throws Exception {
        when(datasetHarmonizationService.deleteDatasetHarmonization("HARMONIZED", "SOURCE"))
            .thenReturn(new ResponseEntity<>(HttpStatus.NOT_FOUND));

        mockMvc
            .perform(delete("/api/dataset/harmonization").param("harmonizedDatasetRef", "HARMONIZED").param("sourceDatasetRef", "SOURCE"))
            .andExpect(status().isNotFound());
    }
}
