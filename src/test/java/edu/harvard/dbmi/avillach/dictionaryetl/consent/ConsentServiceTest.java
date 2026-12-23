package edu.harvard.dbmi.avillach.dictionaryetl.consent;

import edu.harvard.dbmi.avillach.dictionaryetl.dataset.DatasetModel;
import edu.harvard.dbmi.avillach.dictionaryetl.dataset.DatasetService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ConsentServiceTest {

    private static final String REF = "REF";
    private static final Long DATASET_ID = 7L;
    private static final String CSV_HEADER = "datasetRef,consentCode,description,participantCount,variableCount,sampleCount,authz\n";

    @Mock
    private ConsentRepository consentRepository;

    @Mock
    private DatasetService datasetService;

    @InjectMocks
    private ConsentService consentService;

    @Test
    void listAllResponse_withoutRef_returnsEveryConsent() {
        ConsentModel consent = existingConsent();
        when(consentRepository.findAll()).thenReturn(List.of(consent));

        ResponseEntity<List<ConsentModel>> response = consentService.listAllResponse(null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(List.of(consent), response.getBody());
        verifyNoInteractions(datasetService);
    }

    @Test
    void listAllResponse_withRef_returnsTheDatasetConsents() {
        ConsentModel consent = existingConsent();
        givenDataset();
        when(consentRepository.findByDatasetId(DATASET_ID)).thenReturn(List.of(consent));

        ResponseEntity<List<ConsentModel>> response = consentService.listAllResponse(REF);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(List.of(consent), response.getBody());
    }

    @Test
    void listAllResponse_whenEmpty_returnsNoContent() {
        when(consentRepository.findAll()).thenReturn(List.of());

        ResponseEntity<List<ConsentModel>> response = consentService.listAllResponse(null);

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void listAllResponse_whenDatasetMissing_returnsServerError() {
        when(datasetService.findByRef(REF)).thenReturn(Optional.empty());

        ResponseEntity<List<ConsentModel>> response = consentService.listAllResponse(REF);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateConsent_whenPresent_overwritesItAndReturnsOk() {
        ConsentModel existing = existingConsent();
        givenDataset();
        givenConsent("c1", existing);
        when(consentRepository.save(existing)).thenReturn(existing);

        ResponseEntity<ConsentModel> response = consentService.updateConsent(REF, "c1", "new desc", "new authz", 1L, 2L, 3L);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(existing, response.getBody());
        assertConsent(existing, "c1", "new desc", "new authz", 1L, 2L, 3L);
    }

    @Test
    void updateConsent_whenAbsent_createsItAndReturnsCreated() {
        givenDataset();
        when(consentRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        ResponseEntity<ConsentModel> response = consentService.updateConsent(REF, "c1", "desc", "authz", 1L, 2L, 3L);

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertConsent(response.getBody(), "c1", "desc", "authz", 1L, 2L, 3L);
    }

    @Test
    void updateConsent_whenInsertFails_returnsServerError() {
        givenDataset();
        when(consentRepository.save(any())).thenThrow(new DataIntegrityViolationException("insert failed"));

        ResponseEntity<ConsentModel> response = consentService.updateConsent(REF, "c1", "desc", "authz", 1L, 2L, 3L);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateConsent_whenUpdateFails_throws() {
        ConsentModel existing = existingConsent();
        givenDataset();
        givenConsent("c1", existing);
        when(consentRepository.save(existing)).thenThrow(new DataIntegrityViolationException("update failed"));

        assertThrows(DataIntegrityViolationException.class, () -> consentService.updateConsent(REF, "c1", "desc", "authz", 1L, 2L, 3L));
    }

    @Test
    void updateConsent_whenDatasetMissing_throws() {
        when(datasetService.findByRef(REF)).thenReturn(Optional.empty());

        assertThrows(NoSuchElementException.class, () -> consentService.updateConsent(REF, "c1", "desc", "authz", 1L, 2L, 3L));
        verifyNoInteractions(consentRepository);
    }

    @Test
    void updateConsentsFromCsv_updatesAndCreatesConsents() {
        ConsentModel existing = existingConsent();
        givenDataset();
        givenConsent("c1", existing);
        String csv = CSV_HEADER + "REF,c1,\"new, desc\",1,2,3,new authz\nREF,c2,second,4,5,6,authz2\n";

        ResponseEntity<Object> response = consentService.updateConsentsFromCsv(REF, csv);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("Successfully created/updated 2 consents for REF", response.getBody());
        List<ConsentModel> saved = savedConsents(2);
        assertSame(existing, saved.get(0));
        assertConsent(existing, "c1", "new, desc", "new authz", 1L, 2L, 3L);
        assertConsent(saved.get(1), "c2", "second", "authz2", 4L, 5L, 6L);
    }

    @Test
    void updateConsentsFromCsv_storesInvalidCountsAsMinusOne_andSkipsShortRows() {
        givenDataset();
        String csv = CSV_HEADER + "REF,short row\nREF,c1,desc,,abc,1.5,authz\n";

        ResponseEntity<Object> response = consentService.updateConsentsFromCsv(REF, csv);

        assertEquals("Successfully created/updated 1 consents for REF", response.getBody());
        assertConsent(savedConsents(1).getFirst(), "c1", "desc", "authz", -1L, -1L, -1L);
    }

    @Test
    void updateConsentsFromCsv_whenRowFails_throwsAfterSavingEarlierRows() {
        givenDataset();
        when(consentRepository.save(any())).thenReturn(existingConsent()).thenThrow(new DataIntegrityViolationException("row failed"));
        String csv = CSV_HEADER + "REF,c1,desc,1,2,3,authz\nREF,c2,desc,1,2,3,authz\nREF,c3,desc,1,2,3,authz\n";

        assertThrows(DataIntegrityViolationException.class, () -> consentService.updateConsentsFromCsv(REF, csv));

        assertEquals(List.of("c1", "c2"), savedConsents(2).stream().map(ConsentModel::getConsentCode).toList());
    }

    @Test
    void updateConsentsFromCsv_whenDatasetMissing_returnsNotFound() {
        when(datasetService.findByRef(REF)).thenReturn(Optional.empty());

        ResponseEntity<Object> response = consentService.updateConsentsFromCsv(REF, CSV_HEADER);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        assertEquals("Dataset not found: REF.", response.getBody());
    }

    @Test
    void updateConsentsFromCsv_whenHeaderMissing_returnsBadRequest() {
        givenDataset();

        ResponseEntity<Object> response = consentService.updateConsentsFromCsv(REF, "datasetRef,consentCode\nREF,c1\n");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals("Headers in Consent ingest file incorrect for REF", response.getBody());
    }

    @Test
    void updateConsentsFromCsv_whenNoRows_returnsBadRequest() {
        givenDataset();

        ResponseEntity<Object> response = consentService.updateConsentsFromCsv(REF, CSV_HEADER);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals("No csv records found in input file.", response.getBody());
    }

    @Test
    void updateConsentsFromCsv_whenUnreadable_returnsBadRequest() {
        givenDataset();

        ResponseEntity<Object> response = consentService.updateConsentsFromCsv(REF, CSV_HEADER + "REF,\"unterminated");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertTrue(response.getBody().toString().startsWith("Error reading consent ingestion csv for REF. Error: \n"));
        verifyNoInteractions(consentRepository);
    }

    @Test
    void updateConsentCounts_updatesOnlyTheGivenCounts() {
        ConsentModel existing = existingConsent();
        givenDataset();
        givenConsent("c1", existing);
        when(consentRepository.save(existing)).thenReturn(existing);

        ResponseEntity<ConsentModel> response =
            consentService.updateConsentCounts(REF, "c1", Optional.empty(), Optional.of(2L), Optional.empty());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(existing, response.getBody());
        assertConsent(existing, "c1", "old desc", "old authz", 10L, 2L, 30L);
    }

    @Test
    void updateConsentCounts_whenAbsent_returnsNotFound() {
        givenDataset();

        ResponseEntity<ConsentModel> response =
            consentService.updateConsentCounts(REF, "c1", Optional.of(1L), Optional.of(2L), Optional.of(3L));

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        verify(consentRepository, never()).save(any());
    }

    @Test
    void deleteConsent_whenPresent_deletesItAndReturnsNoContent() {
        ConsentModel existing = existingConsent();
        givenDataset();
        givenConsent("c1", existing);

        ResponseEntity<ConsentModel> response = consentService.deleteConsent(REF, "c1");

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        verify(consentRepository).delete(existing);
    }

    @Test
    void deleteConsent_whenAbsent_returnsNotFound() {
        givenDataset();

        ResponseEntity<ConsentModel> response = consentService.deleteConsent(REF, "c1");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        verify(consentRepository, never()).delete(any());
    }

    private void givenDataset() {
        DatasetModel dataset = new DatasetModel(REF, "Full Name", "ABV", "Desc");
        dataset.setDatasetId(DATASET_ID);
        when(datasetService.findByRef(REF)).thenReturn(Optional.of(dataset));
    }

    private void givenConsent(String consentCode, ConsentModel consent) {
        lenient().when(consentRepository.findByConsentCodeAndDatasetId(any(), any())).thenReturn(Optional.empty());
        when(consentRepository.findByConsentCodeAndDatasetId(consentCode, DATASET_ID)).thenReturn(Optional.of(consent));
    }

    private List<ConsentModel> savedConsents(int count) {
        ArgumentCaptor<ConsentModel> saved = ArgumentCaptor.forClass(ConsentModel.class);
        verify(consentRepository, times(count)).save(saved.capture());
        return saved.getAllValues();
    }

    private static ConsentModel existingConsent() {
        return new ConsentModel(DATASET_ID, "c1", "old desc", "old authz", 10L, 20L, 30L);
    }

    private static void assertConsent(
        ConsentModel consent, String consentCode, String description, String authz, Long participantCount, Long variableCount,
        Long sampleCount
    ) {
        assertEquals(DATASET_ID, consent.getDatasetId());
        assertEquals(consentCode, consent.getConsentCode());
        assertEquals(description, consent.getDescription());
        assertEquals(authz, consent.getAuthz());
        assertEquals(participantCount, consent.getParticipantCount());
        assertEquals(variableCount, consent.getVariableCount());
        assertEquals(sampleCount, consent.getSampleCount());
    }
}
