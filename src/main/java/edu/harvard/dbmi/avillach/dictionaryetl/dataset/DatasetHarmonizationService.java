package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

import java.util.NoSuchElementException;
import java.util.Optional;

@Service
public class DatasetHarmonizationService {

    private static final Logger log = LoggerFactory.getLogger(DatasetHarmonizationService.class);

    private final DatasetHarmonizationRepository datasetHarmonizationRepository;
    private final DatasetService datasetService;

    @Autowired
    public DatasetHarmonizationService(DatasetHarmonizationRepository datasetHarmonizationRepository, DatasetService datasetService) {
        this.datasetHarmonizationRepository = datasetHarmonizationRepository;
        this.datasetService = datasetService;
    }

    /**
     * Links a source dataset to a harmonized dataset, or leaves the link as it is when it already exists.
     *
     * @return 201 with the new or existing link, or 500 when the insert fails
     * @throws NoSuchElementException when either dataset does not exist
     */
    public ResponseEntity<DatasetHarmonizationModel> updateDatasetHarmonization(String harmonizedDatasetRef, String sourceDatasetRef) {
        Long harmonizedDatasetId = datasetService.findByRef(harmonizedDatasetRef).get().getDatasetId();
        Long sourceDatasetId = datasetService.findByRef(sourceDatasetRef).get().getDatasetId();
        Optional<DatasetHarmonizationModel> existingHarmonization =
            datasetHarmonizationRepository.findBySourceDatasetIdAndHarmonizedDatasetId(sourceDatasetId, harmonizedDatasetId);

        if (existingHarmonization.isEmpty()) {
            try {
                DatasetHarmonizationModel newDatasetHarmonization =
                    datasetHarmonizationRepository.save(new DatasetHarmonizationModel(harmonizedDatasetId, sourceDatasetId));
                return new ResponseEntity<>(newDatasetHarmonization, HttpStatus.CREATED);
            } catch (Exception e) {
                log.error("Could not create the dataset harmonization", e);
                return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
            }
        } else {
            return new ResponseEntity<>(existingHarmonization.get(), HttpStatus.CREATED);
        }
    }

    /**
     * Deletes the link between a source dataset and a harmonized dataset.
     *
     * @return 204 when the link was deleted, or 404 when the datasets are not linked
     * @throws NoSuchElementException when either dataset does not exist
     */
    public ResponseEntity<DatasetHarmonizationModel> deleteDatasetHarmonization(String harmonizedDatasetRef, String sourceDatasetRef) {
        Long harmonizedDatasetId = datasetService.findByRef(harmonizedDatasetRef).get().getDatasetId();
        Long sourceDatasetId = datasetService.findByRef(sourceDatasetRef).get().getDatasetId();
        Optional<DatasetHarmonizationModel> datasetHarmonizationData =
            datasetHarmonizationRepository.findBySourceDatasetIdAndHarmonizedDatasetId(sourceDatasetId, harmonizedDatasetId);

        if (datasetHarmonizationData.isPresent()) {
            datasetHarmonizationRepository.delete(datasetHarmonizationData.get());
            return new ResponseEntity<>(HttpStatus.NO_CONTENT);
        } else {
            return new ResponseEntity<>(HttpStatus.NOT_FOUND);
        }
    }
}
