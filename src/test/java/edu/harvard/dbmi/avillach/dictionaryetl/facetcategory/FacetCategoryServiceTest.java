package edu.harvard.dbmi.avillach.dictionaryetl.facetcategory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DataRetrievalFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class FacetCategoryServiceTest {

    private static final String NAME = "category";

    @Mock
    private FacetCategoryRepository facetCategoryRepository;

    @Mock
    private FacetCategoryMetaRepository facetCategoryMetaRepository;

    @InjectMocks
    private FacetCategoryService facetCategoryService;

    @Test
    void listAllResponse_returnsEveryFacetCategory() {
        FacetCategoryModel facetCategory = existingFacetCategory();
        when(facetCategoryRepository.findAll()).thenReturn(List.of(facetCategory));

        ResponseEntity<List<FacetCategoryModel>> response = facetCategoryService.listAllResponse();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(List.of(facetCategory), response.getBody());
    }

    @Test
    void listAllResponse_whenEmpty_returnsNoContent() {
        when(facetCategoryRepository.findAll()).thenReturn(List.of());

        ResponseEntity<List<FacetCategoryModel>> response = facetCategoryService.listAllResponse();

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void listAllResponse_whenLookupFails_returnsServerError() {
        when(facetCategoryRepository.findAll()).thenThrow(new DataRetrievalFailureException("lookup failed"));

        ResponseEntity<List<FacetCategoryModel>> response = facetCategoryService.listAllResponse();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateFacetCategory_whenPresent_overwritesItAndReturnsOk() {
        FacetCategoryModel existing = existingFacetCategory();
        when(facetCategoryRepository.findByName(NAME)).thenReturn(Optional.of(existing));
        when(facetCategoryRepository.save(existing)).thenReturn(existing);

        ResponseEntity<FacetCategoryModel> response = facetCategoryService.updateFacetCategory(NAME, "New Display", "new desc");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(existing, response.getBody());
        assertFacetCategory(existing, "New Display", "new desc");
    }

    @Test
    void updateFacetCategory_whenAbsent_createsItAndReturnsCreated() {
        when(facetCategoryRepository.findByName(NAME)).thenReturn(Optional.empty());
        when(facetCategoryRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        ResponseEntity<FacetCategoryModel> response = facetCategoryService.updateFacetCategory(NAME, "Display", "desc");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertFacetCategory(response.getBody(), "Display", "desc");
    }

    @Test
    void updateFacetCategory_whenInsertFails_returnsServerError() {
        when(facetCategoryRepository.findByName(NAME)).thenReturn(Optional.empty());
        when(facetCategoryRepository.save(any())).thenThrow(new DataIntegrityViolationException("insert failed"));

        ResponseEntity<FacetCategoryModel> response = facetCategoryService.updateFacetCategory(NAME, "Display", "desc");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertNull(response.getBody());
    }

    @Test
    void updateFacetCategory_whenUpdateFails_throws() {
        FacetCategoryModel existing = existingFacetCategory();
        when(facetCategoryRepository.findByName(NAME)).thenReturn(Optional.of(existing));
        when(facetCategoryRepository.save(existing)).thenThrow(new DataIntegrityViolationException("update failed"));

        assertThrows(DataIntegrityViolationException.class, () -> facetCategoryService.updateFacetCategory(NAME, "Display", "desc"));
    }

    @Test
    void deleteFacetCategory_whenPresent_deletesItAndReturnsOk() {
        FacetCategoryModel existing = existingFacetCategory();
        when(facetCategoryRepository.findByName(NAME)).thenReturn(Optional.of(existing));

        ResponseEntity<HttpStatus> response = facetCategoryService.deleteFacetCategory(NAME);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNull(response.getBody());
        verify(facetCategoryRepository).delete(existing);
    }

    @Test
    void deleteFacetCategory_whenAbsent_returnsNotFound() {
        when(facetCategoryRepository.findByName(NAME)).thenReturn(Optional.empty());

        ResponseEntity<HttpStatus> response = facetCategoryService.deleteFacetCategory(NAME);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        verify(facetCategoryRepository, never()).delete(any());
    }

    @Test
    void deleteAllFacetCategories_deletesEverythingAndReturnsOk() {
        ResponseEntity<HttpStatus> response = facetCategoryService.deleteAllFacetCategories();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNull(response.getBody());
        verify(facetCategoryRepository).deleteAll();
    }

    private static FacetCategoryModel existingFacetCategory() {
        return new FacetCategoryModel(NAME, "Old Display", "old desc");
    }

    private static void assertFacetCategory(FacetCategoryModel facetCategory, String display, String description) {
        assertEquals(NAME, facetCategory.getName());
        assertEquals(display, facetCategory.getDisplay());
        assertEquals(description, facetCategory.getDescription());
    }
}
