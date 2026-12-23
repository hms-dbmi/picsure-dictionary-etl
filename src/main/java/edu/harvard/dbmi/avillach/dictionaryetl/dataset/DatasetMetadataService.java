package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.RFC4180Parser;
import com.opencsv.exceptions.CsvException;
import edu.harvard.dbmi.avillach.dictionaryetl.Utility.CSVUtility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.io.StringReader;
import java.util.*;

@Service
public class DatasetMetadataService {

    private static final Logger log = LoggerFactory.getLogger(DatasetMetadataService.class);

    private final DatasetMetadataRepository datasetMetadataRepository;
    private final DatasetService datasetService;

    @Autowired
    public DatasetMetadataService(DatasetMetadataRepository datasetMetadataRepository, DatasetService datasetService) {
        this.datasetMetadataRepository = datasetMetadataRepository;
        this.datasetService = datasetService;
    }

    public List<DatasetMetadataModel> findByDatasetID(long datasetID) {
        return this.datasetMetadataRepository.findByDatasetId(datasetID);
    }

    /**
     *
     * @return A list of all the metadata set key values
     */
    public List<String> getAllKeyNames(Long[] datasetIDs) {
        return this.datasetMetadataRepository.findByDatasetID(datasetIDs);
    }

    /**
     * Lists dataset metadata, limited to one dataset when a ref is given.
     *
     * @param datasetRef the dataset ref, or empty for all metadata in the dictionary
     * @return 200 with the metadata, 204 when there is none, or 500 when the lookup fails or the dataset does not exist
     */
    public ResponseEntity<List<DatasetMetadataModel>> listAllResponse(Optional<String> datasetRef) {
        try {
            List<DatasetMetadataModel> datasetMetadataModels = new ArrayList<>();

            if (datasetRef.isEmpty()) {
                datasetMetadataModels.addAll(datasetMetadataRepository.findAll());
            } else {
                Long datasetId = datasetService.findByRef(datasetRef.get()).get().getDatasetId();
                datasetMetadataModels.addAll(datasetMetadataRepository.findByDatasetId(datasetId));
            }
            if (datasetMetadataModels.isEmpty()) {
                return new ResponseEntity<>(HttpStatus.NO_CONTENT);
            }
            return new ResponseEntity<>(datasetMetadataModels, HttpStatus.OK);
        } catch (Exception e) {
            log.error("Could not list dataset metadata", e);
            return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Creates the metadata entry, or overwrites its value when the dataset already has this key.
     *
     * @return 200 with the updated entry, 201 with the new entry, or 500 when the save fails
     * @throws NoSuchElementException when the dataset does not exist
     */
    public ResponseEntity<DatasetMetadataModel> updateDatasetMetadata(String datasetRef, String key, String values) {
        Long datasetId = datasetService.findByRef(datasetRef).get().getDatasetId();
        Optional<DatasetMetadataModel> datasetMetadataData = datasetMetadataRepository.findByDatasetIdAndKey(datasetId, key);

        try {
            if (datasetMetadataData.isPresent()) {
                DatasetMetadataModel existingDatasetMetadata = datasetMetadataData.get();
                existingDatasetMetadata.setValue(values);
                return new ResponseEntity<>(datasetMetadataRepository.save(existingDatasetMetadata), HttpStatus.OK);
            } else {
                DatasetMetadataModel newDatasetMetadata = datasetMetadataRepository.save(new DatasetMetadataModel(datasetId, key, values));
                return new ResponseEntity<>(newDatasetMetadata, HttpStatus.CREATED);
            }
        } catch (Exception e) {
            log.error("Could not save the dataset metadata", e);
            return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Deletes one metadata entry.
     *
     * @return 204 when the entry was deleted, or 404 when the dataset has no entry with this key
     * @throws NoSuchElementException when the dataset does not exist
     */
    public ResponseEntity<DatasetMetadataModel> deleteDatasetMetadata(String datasetRef, String key) {
        Long datasetId = datasetService.findByRef(datasetRef).get().getDatasetId();
        Optional<DatasetMetadataModel> datasetMetadataData = datasetMetadataRepository.findByDatasetIdAndKey(datasetId, key);

        if (datasetMetadataData.isPresent()) {
            datasetMetadataRepository.delete(datasetMetadataData.get());
            return new ResponseEntity<>(HttpStatus.NO_CONTENT);
        } else {
            return new ResponseEntity<>(HttpStatus.NOT_FOUND);
        }
    }

    /**
     * Creates or updates one dataset per CSV row, and one metadata entry for each extra column with a value. Blank values are skipped and
     * leave an existing entry as it is. The whole upload is one transaction, so a failing row saves nothing.
     *
     * @param input the CSV text, header row included
     * @return 201 with the number of saved datasets and metadata entries, or 400 when the CSV cannot be read, lacks a required header, or
     *         has no rows
     */
    @Transactional
    public ResponseEntity<Object> updateDatasetsFromCsv(String input) {
        Map<String, Integer> headerMap;
        List<String> metaColumnNames;
        List<String[]> datasets;
        RFC4180Parser csvParser = new RFC4180Parser();
        try (CSVReader reader = new CSVReaderBuilder(new StringReader(input)).withCSVParser(csvParser).build()) {
            String[] header = reader.readNext();
            headerMap = CSVUtility.buildCsvInputsHeaderMap(header);
            String[] coreDatasetHeaders = {"ref", "full_name", "abbreviation", "description"};
            metaColumnNames = CSVUtility.getExtraColumns(coreDatasetHeaders, headerMap);
            if (metaColumnNames == null) {
                return new ResponseEntity<>("Headers in dataset ingest file incorrect", HttpStatus.BAD_REQUEST);
            }
            datasets = reader.readAll();
            datasets.remove(header);
        } catch (IOException | CsvException e) {
            return new ResponseEntity<>(
                "Error reading dataset ingestion csv. Error: \n" + Arrays.toString(e.getStackTrace()), HttpStatus.BAD_REQUEST
            );
        }
        if (datasets.isEmpty()) {
            return new ResponseEntity<>("No csv records found in dataset input file.", HttpStatus.BAD_REQUEST);
        }
        int datasetUpdateCount = 0;
        int metaUpdateCount = 0;

        for (String[] dataset : datasets) {
            String ref = dataset[headerMap.get("ref")];
            String fullName = dataset[headerMap.get("full_name")];
            String abbreviation = dataset[headerMap.get("abbreviation")];
            String description = dataset[headerMap.get("description")];
            Optional<DatasetModel> datasetData = datasetService.findByRef(ref);
            DatasetModel datasetModel;
            if (datasetData.isPresent()) {
                datasetModel = datasetData.get();
                datasetModel.setAbbreviation(abbreviation);
                datasetModel.setDescription(description);
                datasetModel.setFullName(fullName);
            } else {
                datasetModel = new DatasetModel(ref, fullName, abbreviation, description);
            }
            datasetService.save(datasetModel);
            datasetUpdateCount++;
            for (String key : metaColumnNames) {
                String value = dataset[headerMap.get(key)];
                if (!value.isBlank()) {
                    DatasetMetadataModel dmModel = datasetMetadataRepository.findByDatasetIdAndKey(datasetModel.getDatasetId(), key)
                        .orElse(new DatasetMetadataModel(datasetModel.getDatasetId(), key, value));
                    dmModel.setValue(value);
                    datasetMetadataRepository.save(dmModel);
                    metaUpdateCount++;
                }
            }
        }
        return new ResponseEntity<>(
            "Successfully created/updated " + datasetUpdateCount + " datasets and " + metaUpdateCount
                + " dataset metadata entries from input csv.",
            HttpStatus.CREATED
        );
    }
}
