package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DatasetServiceTest {

    @Mock
    private DatasetRepository datasetRepository;

    @InjectMocks
    private DatasetService datasetService;

    @Test
    void deleteByRef_shouldDelegateToRepository_andReturnDeletedCount_nonZero() {
        String ref = "TEST_REF";
        when(datasetRepository.deleteByRef(ref)).thenReturn(1);

        int deleted = datasetService.deleteByRef(ref);

        assertEquals(1, deleted);
        verify(datasetRepository, times(1)).deleteByRef(ref);
        verifyNoMoreInteractions(datasetRepository);
    }

    @Test
    void deleteByRef_shouldDelegateToRepository_andReturnDeletedCount_zero() {
        String ref = "MISSING_REF";
        when(datasetRepository.deleteByRef(ref)).thenReturn(0);

        int deleted = datasetService.deleteByRef(ref);

        assertEquals(0, deleted);
        verify(datasetRepository, times(1)).deleteByRef(ref);
        verifyNoMoreInteractions(datasetRepository);
    }

    @Test
    void listAllResponse_returnsEveryDataset() {
        DatasetModel dataset = existingDataset();
        when(datasetRepository.findAll()).thenReturn(List.of(dataset));

        ResponseEntity<List<DatasetModel>> response = datasetService.listAllResponse();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(List.of(dataset), response.getBody());
    }

    @Test
    void listAllResponse_whenEmpty_returnsNoContent() {
        when(datasetRepository.findAll()).thenReturn(List.of());

        ResponseEntity<List<DatasetModel>> response = datasetService.listAllResponse();

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void listAllResponse_whenLookupFails_returnsServerError() {
        when(datasetRepository.findAll()).thenThrow(new IllegalStateException("lookup failed"));

        ResponseEntity<List<DatasetModel>> response = datasetService.listAllResponse();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateDataset_whenPresent_overwritesItAndReturnsOk() {
        DatasetModel existing = existingDataset();
        when(datasetRepository.findByRef("REF")).thenReturn(Optional.of(existing));
        when(datasetRepository.save(existing)).thenReturn(existing);

        ResponseEntity<DatasetModel> response = datasetService.updateDataset("REF", "new name", "new abv", "new desc");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(existing, response.getBody());
        assertDataset(existing, "new name", "new abv", "new desc");
    }

    @Test
    void updateDataset_whenAbsent_createsItAndReturnsCreated() {
        when(datasetRepository.findByRef("REF")).thenReturn(Optional.empty());
        when(datasetRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        ResponseEntity<DatasetModel> response = datasetService.updateDataset("REF", "name", "abv", "desc");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertDataset(response.getBody(), "name", "abv", "desc");
    }

    @Test
    void updateDataset_whenInsertFails_returnsServerError() {
        when(datasetRepository.findByRef("REF")).thenReturn(Optional.empty());
        when(datasetRepository.save(any())).thenThrow(new DataIntegrityViolationException("insert failed"));

        ResponseEntity<DatasetModel> response = datasetService.updateDataset("REF", "name", "abv", "desc");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateDataset_whenUpdateFails_throws() {
        DatasetModel existing = existingDataset();
        when(datasetRepository.findByRef("REF")).thenReturn(Optional.of(existing));
        when(datasetRepository.save(existing)).thenThrow(new DataIntegrityViolationException("update failed"));

        assertThrows(DataIntegrityViolationException.class, () -> datasetService.updateDataset("REF", "name", "abv", "desc"));
    }

    @Test
    void deleteAllDatasets_deletesEverythingAndReturnsOk() {
        ResponseEntity<String> response = datasetService.deleteAllDatasets();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("All datasets deleted", response.getBody());
        verify(datasetRepository).deleteAll();
    }

    private static DatasetModel existingDataset() {
        return new DatasetModel("REF", "old name", "old abv", "old desc");
    }

    private static void assertDataset(DatasetModel dataset, String fullName, String abbreviation, String description) {
        assertEquals("REF", dataset.getRef());
        assertEquals(fullName, dataset.getFullName());
        assertEquals(abbreviation, dataset.getAbbreviation());
        assertEquals(description, dataset.getDescription());
    }
}
