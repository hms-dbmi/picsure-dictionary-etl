package edu.harvard.dbmi.avillach.dictionaryetl.consent;

import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.RFC4180Parser;
import com.opencsv.exceptions.CsvException;
import edu.harvard.dbmi.avillach.dictionaryetl.Utility.CSVUtility;
import edu.harvard.dbmi.avillach.dictionaryetl.dataset.DatasetModel;
import edu.harvard.dbmi.avillach.dictionaryetl.dataset.DatasetService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.StringReader;
import java.util.*;

@Service
public class ConsentService {

    private final ConsentRepository consentRepository;
    private final DatasetService datasetService;

    @Autowired
    public ConsentService(ConsentRepository consentRepository, DatasetService datasetService) {
        this.consentRepository = consentRepository;
        this.datasetService = datasetService;
    }

    public List<ConsentModel> findByDatasetID(Long datasetId) {
        return consentRepository.findByDatasetId(datasetId);
    }

    public int deleteByDatasetRef(String ref) {
        return consentRepository.deleteByDatasetRef(ref);
    }

    /**
     * Lists consents, limited to one dataset when a ref is given.
     *
     * @param datasetRef the dataset ref, or null for every consent in the dictionary
     * @return 200 with the consents, 204 when there are none, or 500 when the lookup fails or the dataset does not exist
     */
    public ResponseEntity<List<ConsentModel>> listAllResponse(String datasetRef) {
        try {
            List<ConsentModel> consentModels = new ArrayList<>();

            if (datasetRef == null) {
                consentModels.addAll(consentRepository.findAll());
            } else {
                Long datasetId = datasetService.findByRef(datasetRef).get().getDatasetId();
                consentModels.addAll(consentRepository.findByDatasetId(datasetId));
            }
            if (consentModels.isEmpty()) {
                return new ResponseEntity<>(HttpStatus.NO_CONTENT);
            }
            return new ResponseEntity<>(consentModels, HttpStatus.OK);
        } catch (Exception e) {
            System.out.println(e.getLocalizedMessage());
            return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Creates the consent, or overwrites every field when the dataset already has one with this code.
     *
     * @return 200 with the updated consent, 201 with the new consent, or 500 when the insert fails
     * @throws NoSuchElementException when the dataset does not exist
     */
    public ResponseEntity<ConsentModel> updateConsent(
        String datasetRef, String consentCode, String description, String authz, Long participantCount, Long variableCount, Long sampleCount
    ) {
        Long datasetId = datasetService.findByRef(datasetRef).get().getDatasetId();
        Optional<ConsentModel> consentData = consentRepository.findByConsentCodeAndDatasetId(consentCode, datasetId);

        if (consentData.isPresent()) {
            ConsentModel existingConsent = consentData.get();
            existingConsent.setDatasetId(datasetId);
            existingConsent.setConsentCode(consentCode);
            existingConsent.setDescription(description);
            existingConsent.setAuthz(authz);
            existingConsent.setParticipantCount(participantCount);
            existingConsent.setVariableCount(variableCount);
            existingConsent.setSampleCount(sampleCount);
            return new ResponseEntity<>(consentRepository.save(existingConsent), HttpStatus.OK);
        } else {
            try {
                ConsentModel newConsent = consentRepository
                    .save(new ConsentModel(datasetId, consentCode, description, authz, participantCount, variableCount, sampleCount));
                return new ResponseEntity<>(newConsent, HttpStatus.CREATED);
            } catch (Exception e) {
                System.out.println(e.getLocalizedMessage());
                return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
            }
        }
    }

    /**
     * Creates or updates one consent per CSV row. Rows shorter than the header are skipped and counts that are not numbers are stored as
     * -1. Each row is saved in its own transaction, so rows before a failing row stay saved.
     *
     * @param datasetRef the dataset that owns every row
     * @param input the CSV text, header row included
     * @return 200 with the number of saved rows, 404 when the dataset does not exist, or 400 when the CSV cannot be read, lacks a required
     *         header, or has no rows
     */
    public ResponseEntity<Object> updateConsentsFromCsv(String datasetRef, String input) {
        Optional<DatasetModel> datasetData = datasetService.findByRef(datasetRef);
        Long datasetId;
        if (datasetData.isPresent()) {
            datasetId = datasetData.get().getDatasetId();
        } else {
            return new ResponseEntity<>("Dataset not found: " + datasetRef + ".", HttpStatus.NOT_FOUND);
        }
        List<String[]> consents;
        Map<String, Integer> headerMap;
        RFC4180Parser csvParser = new RFC4180Parser();
        try (CSVReader reader = new CSVReaderBuilder(new StringReader(input)).withCSVParser(csvParser).build()) {
            String[] header = reader.readNext();
            headerMap = CSVUtility.buildCsvInputsHeaderMap(header);
            String[] coreConsentHeaders =
                {"datasetRef", "consentCode", "description", "participantCount", "variableCount", "sampleCount", "authz"};
            if (!headerMap.keySet().containsAll(Arrays.asList(coreConsentHeaders))) {
                return new ResponseEntity<>("Headers in Consent ingest file incorrect for " + datasetRef, HttpStatus.BAD_REQUEST);
            }
            consents = reader.readAll();
            consents.remove(header);
        } catch (IOException | CsvException e) {
            return new ResponseEntity<>(
                "Error reading consent ingestion csv for " + datasetRef + ". Error: \n" + Arrays.toString(e.getStackTrace()),
                HttpStatus.BAD_REQUEST
            );
        }
        if (consents.isEmpty()) {
            return new ResponseEntity<>("No csv records found in input file.", HttpStatus.BAD_REQUEST);
        }

        int consentUpdateCount = 0;

        for (String[] consent : consents) {
            if (consent.length < headerMap.size()) continue;
            String consentCode = consent[headerMap.get("consentCode")];
            String description = consent[headerMap.get("description")];
            long participantCount;
            long variableCount;
            long sampleCount;
            try {
                participantCount = Long.parseLong(consent[headerMap.get("participantCount")]);
            } catch (NumberFormatException e) {
                participantCount = Long.parseLong("-1");
            }
            try {
                variableCount = Long.parseLong(consent[headerMap.get("variableCount")]);
            } catch (NumberFormatException e) {
                variableCount = Long.parseLong("-1");
            }
            try {
                sampleCount = Long.parseLong(consent[headerMap.get("sampleCount")]);
            } catch (NumberFormatException e) {
                sampleCount = Long.parseLong("-1");
            }
            String authz = consent[headerMap.get("authz")];
            Optional<ConsentModel> consentData = consentRepository.findByConsentCodeAndDatasetId(consentCode, datasetId);
            ConsentModel consentModel;
            if (consentData.isPresent()) {
                consentModel = consentData.get();
                consentModel.setDatasetId(datasetId);
                consentModel.setConsentCode(consentCode);
                consentModel.setDescription(description);
                consentModel.setAuthz(authz);
                consentModel.setParticipantCount(participantCount);
                consentModel.setVariableCount(variableCount);
                consentModel.setSampleCount(sampleCount);
            } else {
                consentModel = new ConsentModel(datasetId, consentCode, description, authz, participantCount, variableCount, sampleCount);
            }
            consentRepository.save(consentModel);
            consentUpdateCount++;
        }

        return new ResponseEntity<>("Successfully created/updated " + consentUpdateCount + " consents for " + datasetRef, HttpStatus.OK);
    }

    /**
     * Updates the counts that are present and leaves the others as they are.
     *
     * @return 200 with the updated consent, or 404 when the dataset has no consent with this code
     * @throws NoSuchElementException when the dataset does not exist
     */
    public ResponseEntity<ConsentModel> updateConsentCounts(
        String datasetRef, String consentCode, Optional<Long> participantCount, Optional<Long> variableCount, Optional<Long> sampleCount
    ) {
        Long datasetId = datasetService.findByRef(datasetRef).get().getDatasetId();
        Optional<ConsentModel> consentData = consentRepository.findByConsentCodeAndDatasetId(consentCode, datasetId);

        if (consentData.isPresent()) {
            ConsentModel existingConsent = consentData.get();
            participantCount.ifPresent(existingConsent::setParticipantCount);
            variableCount.ifPresent(existingConsent::setVariableCount);
            sampleCount.ifPresent(existingConsent::setSampleCount);

            return new ResponseEntity<>(consentRepository.save(existingConsent), HttpStatus.OK);
        } else {
            return new ResponseEntity<>(HttpStatus.NOT_FOUND);
        }
    }

    /**
     * Deletes one consent.
     *
     * @return 204 when the consent was deleted, or 404 when the dataset has no consent with this code
     * @throws NoSuchElementException when the dataset does not exist
     */
    public ResponseEntity<ConsentModel> deleteConsent(String datasetRef, String consentCode) {
        Long datasetId = datasetService.findByRef(datasetRef).get().getDatasetId();
        Optional<ConsentModel> consentData = consentRepository.findByConsentCodeAndDatasetId(consentCode, datasetId);

        if (consentData.isPresent()) {
            consentRepository.delete(consentData.get());
            return new ResponseEntity<>(HttpStatus.NO_CONTENT);
        } else {
            return new ResponseEntity<>(HttpStatus.NOT_FOUND);
        }
    }
}
