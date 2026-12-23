package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.NoSuchElementException;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DatasetHarmonizationServiceTest {

    private static final Long HARMONIZED_ID = 1L;
    private static final Long SOURCE_ID = 2L;

    @Mock
    private DatasetHarmonizationRepository datasetHarmonizationRepository;

    @Mock
    private DatasetService datasetService;

    @InjectMocks
    private DatasetHarmonizationService datasetHarmonizationService;

    @Test
    void updateDatasetHarmonization_whenAbsent_createsItAndReturnsCreated() {
        givenDatasets();
        givenHarmonization(null);
        when(datasetHarmonizationRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        ResponseEntity<DatasetHarmonizationModel> response = datasetHarmonizationService.updateDatasetHarmonization("HARMONIZED", "SOURCE");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertEquals(HARMONIZED_ID, response.getBody().getHarmonizedDatasetId());
        assertEquals(SOURCE_ID, response.getBody().getSourceDatasetId());
    }

    @Test
    void updateDatasetHarmonization_whenPresent_returnsItAsCreatedWithoutSaving() {
        DatasetHarmonizationModel existing = new DatasetHarmonizationModel(HARMONIZED_ID, SOURCE_ID);
        givenDatasets();
        givenHarmonization(existing);

        ResponseEntity<DatasetHarmonizationModel> response = datasetHarmonizationService.updateDatasetHarmonization("HARMONIZED", "SOURCE");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertSame(existing, response.getBody());
        verify(datasetHarmonizationRepository, never()).save(any());
    }

    @Test
    void updateDatasetHarmonization_whenInsertFails_returnsServerError() {
        givenDatasets();
        givenHarmonization(null);
        when(datasetHarmonizationRepository.save(any())).thenThrow(new DataIntegrityViolationException("insert failed"));

        ResponseEntity<DatasetHarmonizationModel> response = datasetHarmonizationService.updateDatasetHarmonization("HARMONIZED", "SOURCE");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateDatasetHarmonization_whenDatasetMissing_throws() {
        when(datasetService.findByRef("HARMONIZED")).thenReturn(Optional.empty());

        assertThrows(NoSuchElementException.class, () -> datasetHarmonizationService.updateDatasetHarmonization("HARMONIZED", "SOURCE"));
        verifyNoInteractions(datasetHarmonizationRepository);
    }

    @Test
    void deleteDatasetHarmonization_whenPresent_deletesItAndReturnsNoContent() {
        DatasetHarmonizationModel existing = new DatasetHarmonizationModel(HARMONIZED_ID, SOURCE_ID);
        givenDatasets();
        givenHarmonization(existing);

        ResponseEntity<DatasetHarmonizationModel> response = datasetHarmonizationService.deleteDatasetHarmonization("HARMONIZED", "SOURCE");

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        verify(datasetHarmonizationRepository).delete(existing);
    }

    @Test
    void deleteDatasetHarmonization_whenAbsent_returnsNotFound() {
        givenDatasets();
        givenHarmonization(null);

        ResponseEntity<DatasetHarmonizationModel> response = datasetHarmonizationService.deleteDatasetHarmonization("HARMONIZED", "SOURCE");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        verify(datasetHarmonizationRepository, never()).delete(any());
    }

    private void givenDatasets() {
        when(datasetService.findByRef("HARMONIZED")).thenReturn(Optional.of(dataset(HARMONIZED_ID)));
        when(datasetService.findByRef("SOURCE")).thenReturn(Optional.of(dataset(SOURCE_ID)));
    }

    private void givenHarmonization(DatasetHarmonizationModel harmonization) {
        when(datasetHarmonizationRepository.findBySourceDatasetIdAndHarmonizedDatasetId(SOURCE_ID, HARMONIZED_ID))
            .thenReturn(Optional.ofNullable(harmonization));
    }

    private static DatasetModel dataset(Long datasetId) {
        DatasetModel dataset = new DatasetModel();
        dataset.setDatasetId(datasetId);
        return dataset;
    }
}
