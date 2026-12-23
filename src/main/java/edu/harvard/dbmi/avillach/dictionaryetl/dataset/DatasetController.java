package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import edu.harvard.dbmi.avillach.dictionaryetl.consent.ConsentService;
import edu.harvard.dbmi.avillach.dictionaryetl.facet.FacetService;
import jakarta.transaction.Transactional;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Optional;

@CrossOrigin(origins = "http://localhost:8081")
@RestController
@RequestMapping("/api")
public class DatasetController {

    private final DatasetService datasetService;
    private final DatasetMetadataService datasetMetadataService;
    private final DatasetHarmonizationService datasetHarmonizationService;
    private final ConsentService consentService;
    private final FacetService facetService;

    @Autowired
    public DatasetController(
        DatasetService datasetService, DatasetMetadataService datasetMetadataService,
        DatasetHarmonizationService datasetHarmonizationService, ConsentService consentService, FacetService facetService
    ) {
        this.datasetService = datasetService;
        this.datasetMetadataService = datasetMetadataService;
        this.datasetHarmonizationService = datasetHarmonizationService;
        this.consentService = consentService;
        this.facetService = facetService;
    }

    @GetMapping("/dataset")
    public ResponseEntity<List<DatasetModel>> getAllDatasetModels() {
        return datasetService.listAllResponse();
    }

    @PutMapping("/dataset")
    public ResponseEntity<DatasetModel> updateDataset(
        @RequestParam String datasetRef, @RequestParam String fullName, @RequestParam String abv, @RequestParam String desc
    ) {
        return datasetService.updateDataset(datasetRef, fullName, abv, desc);
    }

    @PutMapping("/dataset/csv")
    public ResponseEntity<Object> updateDatasetsFromCsv(@RequestBody String input) {
        return datasetMetadataService.updateDatasetsFromCsv(input);
    }

    @Transactional
    @DeleteMapping("/dataset")
    public ResponseEntity<String> deleteDataset(@RequestParam String datasetRef) {
        // Ensure we delete any related rows that are not covered by FK ON DELETE CASCADE
        // Specifically, consents have no FK constraint to dataset in the current test schema
        consentService.deleteByDatasetRef(datasetRef);

        int deletedDatasets = datasetService.deleteByRef(datasetRef);
        facetService.deleteByName(datasetRef);

        if (deletedDatasets == 0) {
            return new ResponseEntity<>("No dataset found to delete", HttpStatus.NO_CONTENT);
        }
        return new ResponseEntity<>("Dataset deleted", HttpStatus.OK);
    }

    @DeleteMapping("/dataset/all")
    public ResponseEntity<String> deleteAllDatasets(@RequestParam String datasetRef) {
        return datasetService.deleteAllDatasets();
    }

    @GetMapping("/dataset/metadata")
    public ResponseEntity<List<DatasetMetadataModel>> getAllDatasetMetadataModels(@RequestParam Optional<String> datasetRef) {
        return datasetMetadataService.listAllResponse(datasetRef);
    }

    @PutMapping("/dataset/metadata")
    public ResponseEntity<DatasetMetadataModel> updateDatasetMetadata(
        @RequestParam String datasetRef, @RequestParam String key, @RequestParam String values
    ) {
        return datasetMetadataService.updateDatasetMetadata(datasetRef, key, values);
    }

    @DeleteMapping("/dataset/metadata")
    public ResponseEntity<DatasetMetadataModel> deleteDatasetMetadata(@RequestParam String datasetRef, @RequestParam String key) {
        return datasetMetadataService.deleteDatasetMetadata(datasetRef, key);
    }

    @PutMapping("/dataset/harmonization")
    public ResponseEntity<DatasetHarmonizationModel> updateDatasetHarmonization(
        @RequestParam String harmonizedDatasetRef, @RequestParam String sourceDatasetRef
    ) {
        return datasetHarmonizationService.updateDatasetHarmonization(harmonizedDatasetRef, sourceDatasetRef);
    }

    @DeleteMapping("/dataset/harmonization")
    public ResponseEntity<DatasetHarmonizationModel> deleteDatasetHarmonization(
        @RequestParam String harmonizedDatasetRef, @RequestParam String sourceDatasetRef
    ) {
        return datasetHarmonizationService.deleteDatasetHarmonization(harmonizedDatasetRef, sourceDatasetRef);
    }
}
