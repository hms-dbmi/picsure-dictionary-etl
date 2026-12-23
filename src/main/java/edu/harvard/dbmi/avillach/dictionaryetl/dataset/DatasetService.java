package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import edu.harvard.dbmi.avillach.dictionaryetl.Utility.CSVUtility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class DatasetService {

    private static final Logger log = LoggerFactory.getLogger(DatasetService.class);

    private final DatasetRepository datasetRepository;

    @Autowired
    public DatasetService(DatasetRepository datasetRepository) {
        this.datasetRepository = datasetRepository;
    }

    @Transactional
    public DatasetModel save(DatasetModel datasetModel) {
        return this.datasetRepository.save(datasetModel);
    }

    public Optional<DatasetModel> findByRef(String datasetRef) {
        return this.datasetRepository.findByRef(datasetRef);
    }

    public List<DatasetModel> findAll() {
        return this.datasetRepository.findAll();
    }

    public List<DatasetModel> findAllByRefs(List<String> refs) {
        return this.datasetRepository.findAllByRef(refs);
    }

    public Map<String, Integer> buildCsvInputsHeaderMap(String[] headers) {
        return CSVUtility.buildCsvInputsHeaderMap(headers);
    }

    public Optional<DatasetModel> findByID(Long datasetId) {
        if (datasetId == null) {
            return Optional.empty();
        }
        return this.datasetRepository.findById(datasetId);
    }

    public List<DataSetRefDto> getAllDatasetRefsSorted() {
        return this.datasetRepository.getAllDatasetRefsSorted();
    }

    public List<DataSetRefDto> getDatasetRefsSorted(String[] datasetRefs) {
        return this.datasetRepository.getDatasetRefsSorted(datasetRefs);
    }

    public int deleteByRef(String datasetRef) {
        return this.datasetRepository.deleteByRef(datasetRef);
    }

    @Transactional
    public void saveAll(List<DatasetModel> newDatasets) {
        this.datasetRepository.saveAll(newDatasets);
    }

    /**
     * Lists every dataset.
     *
     * @return 200 with the datasets, 204 when there are none, or 500 when the lookup fails
     */
    public ResponseEntity<List<DatasetModel>> listAllResponse() {
        try {
            List<DatasetModel> datasetModels = new ArrayList<>(datasetRepository.findAll());

            if (datasetModels.isEmpty()) {
                return new ResponseEntity<>(HttpStatus.NO_CONTENT);
            }
            return new ResponseEntity<>(datasetModels, HttpStatus.OK);
        } catch (Exception e) {
            log.error("Could not list datasets", e);
            return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Creates the dataset, or overwrites its name, abbreviation and description when one with this ref exists.
     *
     * @return 200 with the updated dataset, 201 with the new dataset, or 500 when the insert fails
     */
    public ResponseEntity<DatasetModel> updateDataset(String datasetRef, String fullName, String abbreviation, String description) {
        Optional<DatasetModel> datasetData = datasetRepository.findByRef(datasetRef);

        if (datasetData.isPresent()) {
            DatasetModel existingDataset = datasetData.get();
            existingDataset.setAbbreviation(abbreviation);
            existingDataset.setDescription(description);
            existingDataset.setFullName(fullName);
            return new ResponseEntity<>(datasetRepository.save(existingDataset), HttpStatus.OK);
        } else {
            try {
                DatasetModel newDataset = datasetRepository.save(new DatasetModel(datasetRef, fullName, abbreviation, description));
                return new ResponseEntity<>(newDataset, HttpStatus.CREATED);
            } catch (Exception e) {
                log.error("Could not create the dataset", e);
                return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
            }
        }
    }

    /**
     * Deletes every dataset.
     *
     * @return 200 when the datasets were deleted
     */
    public ResponseEntity<String> deleteAllDatasets() {
        datasetRepository.deleteAll();
        return new ResponseEntity<>("All datasets deleted", HttpStatus.OK);
    }

}
