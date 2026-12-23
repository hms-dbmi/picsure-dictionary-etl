package edu.harvard.dbmi.avillach.dictionaryetl.dataset;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DatasetMetadataServiceTest {

    private static final Long DATASET_ID = 7L;
    private static final String CSV_HEADER = "ref,full_name,abbreviation,description";

    @Mock
    private DatasetMetadataRepository datasetMetadataRepository;

    @Mock
    private DatasetService datasetService;

    @Mock
    private PlatformTransactionManager transactionManager;

    @InjectMocks
    private DatasetMetadataService datasetMetadataService;

    @Test
    void listAllResponse_withoutRef_returnsAllMetadata() {
        DatasetMetadataModel metadata = new DatasetMetadataModel(DATASET_ID, "key", "value");
        when(datasetMetadataRepository.findAll()).thenReturn(List.of(metadata));

        ResponseEntity<List<DatasetMetadataModel>> response = datasetMetadataService.listAllResponse(Optional.empty());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(List.of(metadata), response.getBody());
        verifyNoInteractions(datasetService);
    }

    @Test
    void listAllResponse_withRef_returnsTheDatasetMetadata() {
        DatasetMetadataModel metadata = new DatasetMetadataModel(DATASET_ID, "key", "value");
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetId(DATASET_ID)).thenReturn(List.of(metadata));

        ResponseEntity<List<DatasetMetadataModel>> response = datasetMetadataService.listAllResponse(Optional.of("REF"));

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(List.of(metadata), response.getBody());
    }

    @Test
    void listAllResponse_whenEmpty_returnsNoContent() {
        when(datasetMetadataRepository.findAll()).thenReturn(List.of());

        ResponseEntity<List<DatasetMetadataModel>> response = datasetMetadataService.listAllResponse(Optional.empty());

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void listAllResponse_whenDatasetMissing_returnsServerError() {
        when(datasetService.findByRef("REF")).thenReturn(Optional.empty());

        ResponseEntity<List<DatasetMetadataModel>> response = datasetMetadataService.listAllResponse(Optional.of("REF"));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateDatasetMetadata_whenPresent_overwritesTheValueAndReturnsOk() {
        DatasetMetadataModel existing = new DatasetMetadataModel(DATASET_ID, "key", "old value");
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "key")).thenReturn(Optional.of(existing));
        when(datasetMetadataRepository.save(existing)).thenReturn(existing);

        ResponseEntity<DatasetMetadataModel> response = datasetMetadataService.updateDatasetMetadata("REF", "key", "new value");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(existing, response.getBody());
        assertEquals("new value", existing.getValue());
    }

    @Test
    void updateDatasetMetadata_whenAbsent_createsItAndReturnsCreated() {
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "key")).thenReturn(Optional.empty());
        when(datasetMetadataRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        ResponseEntity<DatasetMetadataModel> response = datasetMetadataService.updateDatasetMetadata("REF", "key", "value");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertMetadata(response.getBody(), "key", "value");
    }

    @Test
    void updateDatasetMetadata_whenSaveFails_returnsServerError() {
        DatasetMetadataModel existing = new DatasetMetadataModel(DATASET_ID, "key", "old value");
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "key")).thenReturn(Optional.of(existing), Optional.empty());
        when(datasetMetadataRepository.save(any())).thenThrow(new DataIntegrityViolationException("save failed"));

        ResponseEntity<DatasetMetadataModel> update = datasetMetadataService.updateDatasetMetadata("REF", "key", "value");
        ResponseEntity<DatasetMetadataModel> insert = datasetMetadataService.updateDatasetMetadata("REF", "key", "value");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, update.getStatusCode());
        assertNull(update.getBody());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, insert.getStatusCode());
        assertNull(insert.getBody());
    }

    @Test
    void updateDatasetMetadata_whenDatasetMissing_throws() {
        when(datasetService.findByRef("REF")).thenReturn(Optional.empty());

        assertThrows(NoSuchElementException.class, () -> datasetMetadataService.updateDatasetMetadata("REF", "key", "value"));
        verifyNoInteractions(datasetMetadataRepository);
    }

    @Test
    void deleteDatasetMetadata_whenPresent_deletesItAndReturnsNoContent() {
        DatasetMetadataModel existing = new DatasetMetadataModel(DATASET_ID, "key", "value");
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "key")).thenReturn(Optional.of(existing));

        ResponseEntity<DatasetMetadataModel> response = datasetMetadataService.deleteDatasetMetadata("REF", "key");

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        verify(datasetMetadataRepository).delete(existing);
    }

    @Test
    void deleteDatasetMetadata_whenAbsent_returnsNotFound() {
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "key")).thenReturn(Optional.empty());

        ResponseEntity<DatasetMetadataModel> response = datasetMetadataService.deleteDatasetMetadata("REF", "key");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        verify(datasetMetadataRepository, never()).delete(any());
    }

    @Test
    void updateDatasetsFromCsv_updatesAndCreatesDatasets() {
        DatasetModel existing = givenDataset("REF1");
        when(datasetService.findByRef("REF2")).thenReturn(Optional.empty());
        String csv = CSV_HEADER + "\nREF1,\"new, name\",new abv,new desc\nREF2,name,abv,desc\n";

        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv(csv);

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertEquals("Successfully created/updated 2 datasets and 0 dataset metadata entries from input csv.", response.getBody());
        List<DatasetModel> saved = savedDatasets(2);
        assertSame(existing, saved.get(0));
        assertDataset(existing, "REF1", "new, name", "new abv", "new desc");
        assertDataset(saved.get(1), "REF2", "name", "abv", "desc");
        verifyNoInteractions(datasetMetadataRepository);
    }

    @Test
    void updateDatasetsFromCsv_savesExtraColumnsAsMetadata_andSkipsBlankValues() {
        DatasetMetadataModel existing = new DatasetMetadataModel(DATASET_ID, "focus", "old focus");
        givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(anyLong(), anyString())).thenReturn(Optional.empty());
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "focus")).thenReturn(Optional.of(existing));
        String csv = "focus," + CSV_HEADER + ",design,sponsor\nnew focus,REF,name,abv,desc,cohort, \n";

        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv(csv);

        assertEquals("Successfully created/updated 1 datasets and 2 dataset metadata entries from input csv.", response.getBody());
        ArgumentCaptor<DatasetMetadataModel> saved = ArgumentCaptor.forClass(DatasetMetadataModel.class);
        verify(datasetMetadataRepository, times(2)).save(saved.capture());
        assertTrue(saved.getAllValues().contains(existing));
        assertMetadata(existing, "focus", "new focus");
        DatasetMetadataModel created = saved.getAllValues().stream().filter(metadata -> metadata != existing).findFirst().orElseThrow();
        assertMetadata(created, "design", "cohort");
    }

    @Test
    void updateDatasetsFromCsv_whenHeaderMissing_returnsBadRequest() {
        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv("ref,full_name\nREF,name\n");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals("Headers in dataset ingest file incorrect", response.getBody());
        verifyNoInteractions(datasetService, datasetMetadataRepository);
    }

    @Test
    void updateDatasetsFromCsv_whenNoRows_returnsBadRequest() {
        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv(CSV_HEADER + "\n");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals("No csv records found in dataset input file.", response.getBody());
    }

    @Test
    void updateDatasetsFromCsv_whenUnreadable_returnsBadRequest() {
        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv(CSV_HEADER + "\nREF,\"unterminated");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertTrue(response.getBody().toString().startsWith("Error reading dataset ingestion csv. Error: \n"));
        verifyNoInteractions(datasetService, datasetMetadataRepository);
    }

    @Test
    void updateDatasetsFromCsv_whenOnlyANewline_returnsBadRequest() {
        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv("\n");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals("Headers in dataset ingest file incorrect", response.getBody());
        verifyNoInteractions(datasetService, datasetMetadataRepository);
    }

    @Test
    void updateDatasetsFromCsv_whenRefRepeats_countsBothRowsAndKeepsTheLast() {
        DatasetModel existing = givenDataset("REF");
        String csv = CSV_HEADER + "\nREF,first name,first abv,first desc\nREF,last name,last abv,last desc\n";

        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv(csv);

        assertEquals("Successfully created/updated 2 datasets and 0 dataset metadata entries from input csv.", response.getBody());
        assertDataset(existing, "REF", "last name", "last abv", "last desc");
    }

    /**
     * Documents today's behavior: a repeated header is accepted without an error, and only its last column is read.
     */
    @Test
    void updateDatasetsFromCsv_whenHeaderRepeats_currentlyReadsOnlyTheLastColumn() {
        DatasetModel existing = givenDataset("REF");
        when(datasetMetadataRepository.findByDatasetIdAndKey(DATASET_ID, "design")).thenReturn(Optional.empty());
        String csv = CSV_HEADER + ",description,design,design\nREF,name,abv,first desc,last desc,first design,last design\n";

        ResponseEntity<Object> response = datasetMetadataService.updateDatasetsFromCsv(csv);

        assertEquals("Successfully created/updated 1 datasets and 1 dataset metadata entries from input csv.", response.getBody());
        assertDataset(existing, "REF", "name", "abv", "last desc");
        ArgumentCaptor<DatasetMetadataModel> saved = ArgumentCaptor.forClass(DatasetMetadataModel.class);
        verify(datasetMetadataRepository).save(saved.capture());
        assertMetadata(saved.getValue(), "design", "last design");
    }

    @Test
    void updateDatasetsFromCsv_commitsTheUploadOnce() {
        givenDataset("REF");

        transactionalService().updateDatasetsFromCsv(CSV_HEADER + "\nREF,name,abv,desc\nREF,name,abv,desc\n");

        verify(transactionManager).getTransaction(any());
        verify(transactionManager).commit(any());
        verify(transactionManager, never()).rollback(any());
    }

    @Test
    void updateDatasetsFromCsv_whenRowFails_rollsBackTheUpload() {
        givenDataset("REF");
        DatasetMetadataService service = transactionalService();

        assertThrows(
            ArrayIndexOutOfBoundsException.class, () -> service.updateDatasetsFromCsv(CSV_HEADER + "\nREF,name,abv,desc\nREF,short row\n")
        );

        savedDatasets(1);
        verify(transactionManager).getTransaction(any());
        verify(transactionManager).rollback(any());
        verify(transactionManager, never()).commit(any());
    }

    /**
     * Documents today's behavior, which is not a requirement: a blank line is read as a one-column row, so it fails the whole upload with
     * an unhandled exception instead of being skipped or rejected with a 400.
     */
    @Test
    void updateDatasetsFromCsv_whenFileEndsWithABlankLine_currentlyThrowsAndRollsBackTheUpload() {
        givenDataset("REF");
        DatasetMetadataService service = transactionalService();

        assertThrows(ArrayIndexOutOfBoundsException.class, () -> service.updateDatasetsFromCsv(CSV_HEADER + "\nREF,name,abv,desc\n\n"));

        savedDatasets(1);
        verify(transactionManager).rollback(any());
        verify(transactionManager, never()).commit(any());
    }

    private DatasetMetadataService transactionalService() {
        when(transactionManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        ProxyFactory proxyFactory = new ProxyFactory(datasetMetadataService);
        proxyFactory.setProxyTargetClass(true);
        proxyFactory.addAdvice(new TransactionInterceptor(transactionManager, new AnnotationTransactionAttributeSource()));
        return (DatasetMetadataService) proxyFactory.getProxy();
    }

    private DatasetModel givenDataset(String ref) {
        DatasetModel dataset = new DatasetModel(ref, "old name", "old abv", "old desc");
        dataset.setDatasetId(DATASET_ID);
        when(datasetService.findByRef(ref)).thenReturn(Optional.of(dataset));
        return dataset;
    }

    private List<DatasetModel> savedDatasets(int count) {
        ArgumentCaptor<DatasetModel> saved = ArgumentCaptor.forClass(DatasetModel.class);
        verify(datasetService, times(count)).save(saved.capture());
        return saved.getAllValues();
    }

    private static void assertDataset(DatasetModel dataset, String ref, String fullName, String abbreviation, String description) {
        assertEquals(ref, dataset.getRef());
        assertEquals(fullName, dataset.getFullName());
        assertEquals(abbreviation, dataset.getAbbreviation());
        assertEquals(description, dataset.getDescription());
    }

    private static void assertMetadata(DatasetMetadataModel metadata, String key, String value) {
        assertEquals(DATASET_ID, metadata.getDatasetId());
        assertEquals(key, metadata.getKey());
        assertEquals(value, metadata.getValue());
    }
}
