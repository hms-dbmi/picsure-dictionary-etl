package edu.harvard.dbmi.avillach.dictionaryetl.facetcategory;

import java.util.List;
import java.util.Optional;

import jakarta.transaction.Transactional;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@CrossOrigin(origins = "http://localhost:8081")
@RestController
@RequestMapping("/api")
public class FacetCategoryController {

    private final FacetCategoryService facetCategoryService;

    @Autowired
    public FacetCategoryController(FacetCategoryService facetCategoryService) {
        this.facetCategoryService = facetCategoryService;
    }

    @GetMapping("/facetCategory")
    public ResponseEntity<List<FacetCategoryModel>> getAllFacetCategoryModels() {
        return facetCategoryService.listAllResponse();
    }

    @PutMapping("/facetCategory")
    public ResponseEntity<FacetCategoryModel> updateFacetCategory(
        @RequestParam String name, @RequestParam String display,
        @RequestParam String description
    ) {
        return facetCategoryService.updateFacetCategory(name, display, description);
    }

    @DeleteMapping("/facet/category")
    public ResponseEntity<HttpStatus> deleteFacetCategory(@RequestParam String name) {
        return facetCategoryService.deleteFacetCategory(name);
    }

    @DeleteMapping("/facet/category/all")
    public ResponseEntity<HttpStatus> deleteAllFacetCategories(@RequestParam Optional<String> name) {
        return facetCategoryService.deleteAllFacetCategories();
    }


    /*Ingest facet categories from "Ideal Ingest" csv format
        Expected CSV headers:
        name(unique)	display name	description
        */

    @Transactional
    @PutMapping("/facet/category/csv")
    public ResponseEntity<String> updateFacetCategoriesFromCSVs(@RequestBody String input) {
        return facetCategoryService.updateFacetCategoriesFromCSVs(input);
    }

}
