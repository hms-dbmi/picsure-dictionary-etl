package edu.harvard.dbmi.avillach.dictionaryetl.facetcategory;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class FacetCategoryControllerTest {

    @Mock
    private FacetCategoryService facetCategoryService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new FacetCategoryController(facetCategoryService)).build();
    }

    @Test
    void getAllFacetCategoryModels_returnsTheServiceResponse() throws Exception {
        when(facetCategoryService.listAllResponse()).thenReturn(new ResponseEntity<>(List.of(facetCategory()), HttpStatus.OK));

        mockMvc.perform(get("/api/facetCategory")).andExpect(status().isOk()).andExpect(jsonPath("$[0].name").value("category"))
            .andExpect(jsonPath("$[0].display").value("Category")).andExpect(jsonPath("$[0].description").value("desc"));
    }

    @Test
    void updateFacetCategory_passesEveryParameter() throws Exception {
        when(facetCategoryService.updateFacetCategory("category", "Category", "desc"))
            .thenReturn(new ResponseEntity<>(facetCategory(), HttpStatus.CREATED));

        mockMvc.perform(put("/api/facetCategory").param("name", "category").param("display", "Category").param("description", "desc"))
            .andExpect(status().isCreated()).andExpect(jsonPath("$.name").value("category"));
    }

    @Test
    void deleteFacetCategory_passesTheName() throws Exception {
        when(facetCategoryService.deleteFacetCategory("category")).thenReturn(new ResponseEntity<>(HttpStatus.NOT_FOUND));

        mockMvc.perform(delete("/api/facet/category").param("name", "category")).andExpect(status().isNotFound());
    }

    @Test
    void deleteAllFacetCategories_returnsTheServiceResponse() throws Exception {
        when(facetCategoryService.deleteAllFacetCategories()).thenReturn(new ResponseEntity<>(HttpStatus.OK));

        mockMvc.perform(delete("/api/facet/category/all")).andExpect(status().isOk());
    }

    @Test
    void updateFacetCategoriesFromCSVs_passesTheBody() throws Exception {
        when(facetCategoryService.updateFacetCategoriesFromCSVs("csv text"))
            .thenReturn(new ResponseEntity<>("message", HttpStatus.BAD_REQUEST));

        mockMvc.perform(put("/api/facet/category/csv").content("csv text")).andExpect(status().isBadRequest())
            .andExpect(content().string("message"));
    }

    private static FacetCategoryModel facetCategory() {
        return new FacetCategoryModel("category", "Category", "desc");
    }
}
