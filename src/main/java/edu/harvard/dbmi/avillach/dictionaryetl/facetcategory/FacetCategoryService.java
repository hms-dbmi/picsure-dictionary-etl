package edu.harvard.dbmi.avillach.dictionaryetl.facetcategory;

import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.RFC4180Parser;
import com.opencsv.exceptions.CsvException;
import edu.harvard.dbmi.avillach.dictionaryetl.Utility.CSVUtility;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.Query;
import jakarta.transaction.Transactional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.RequestBody;
import java.io.IOException;
import java.io.StringReader;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class FacetCategoryService {

    private static final Logger log = LoggerFactory.getLogger(FacetCategoryService.class);

    private final FacetCategoryRepository facetCategoryRepository;
    private final FacetCategoryMetaRepository facetCategoryMetaRepository;
    @PersistenceContext
            private EntityManager entityManager;
    @Autowired
    public FacetCategoryService(FacetCategoryRepository facetCategoryRepository, FacetCategoryMetaRepository facetCategoryMetaRepository) {
        this.facetCategoryRepository = facetCategoryRepository;
        this.facetCategoryMetaRepository = facetCategoryMetaRepository;
    }

    public FacetCategoryModel save(FacetCategoryModel facetCategoryModel) {
        return this.facetCategoryRepository.save(facetCategoryModel);
    }

    public Optional<FacetCategoryModel> findByName(String name) {
        return this.facetCategoryRepository.findByName(name);
    }

    public List<String> getFacetCategoryMetadataKeyNames() {
        return this.facetCategoryMetaRepository.getFacetCategoryMetadataKeyNames();
    }

    public List<FacetCategoryModel> findAll() {
        return this.facetCategoryRepository.findAll();
    }

    public List<FacetCategoryMeta> findFacetCategoryMetaByFacetCategoriesID(Long[] facetCategoryID) {
        return this.facetCategoryMetaRepository.findByFacetCategoryID(facetCategoryID);
    }

    /**
     * Lists every facet category.
     *
     * @return 200 with the facet categories, 204 when there are none, or 500 when the lookup fails
     */
    public ResponseEntity<List<FacetCategoryModel>> listAllResponse() {
        try {
            List<FacetCategoryModel> facetCategoryModels = new ArrayList<>(facetCategoryRepository.findAll());

            if (facetCategoryModels.isEmpty()) {
                return new ResponseEntity<>(HttpStatus.NO_CONTENT);
            }
            return new ResponseEntity<>(facetCategoryModels, HttpStatus.OK);
        } catch (Exception e) {
            log.error("Could not list facet categories", e);
            return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Creates the facet category, or overwrites the display and description when one with this name exists.
     *
     * @return 200 with the updated facet category, 201 with the new facet category, or 500 when the insert fails
     */
    public ResponseEntity<FacetCategoryModel> updateFacetCategory(String name, String display, String description) {
        Optional<FacetCategoryModel> facetCategoryData = facetCategoryRepository.findByName(name);

        if (facetCategoryData.isPresent()) {
            FacetCategoryModel existingFacetCategory = facetCategoryData.get();
            existingFacetCategory.setDescription(description);
            existingFacetCategory.setDisplay(display);
            return new ResponseEntity<>(facetCategoryRepository.save(existingFacetCategory), HttpStatus.OK);
        } else {
            try {
                FacetCategoryModel newFacetCategory = facetCategoryRepository.save(new FacetCategoryModel(name, display, description));
                return new ResponseEntity<>(newFacetCategory, HttpStatus.CREATED);
            } catch (Exception e) {
                log.error("Could not create the facet category", e);
                return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
            }
        }
    }

    /**
     * Deletes one facet category.
     *
     * @return 200 when the facet category was deleted, or 404 when none has this name
     */
    public ResponseEntity<HttpStatus> deleteFacetCategory(String name) {
        Optional<FacetCategoryModel> facetCategoryData = facetCategoryRepository.findByName(name);

        if (facetCategoryData.isPresent()) {
            facetCategoryRepository.delete(facetCategoryData.get());
            return new ResponseEntity<>(HttpStatus.OK);
        } else {
            return new ResponseEntity<>(HttpStatus.NOT_FOUND);
        }
    }

    /**
     * Deletes every facet category.
     *
     * @return 200 when the facet categories were deleted
     */
    public ResponseEntity<HttpStatus> deleteAllFacetCategories() {
        facetCategoryRepository.deleteAll();
        return new ResponseEntity<>(HttpStatus.OK);
    }

    public String getUpsertCategoryBatchQuery(List<FacetCategoryModel> catModels) {
    String names = "UNNEST(ARRAY[" + StringUtils.collectionToCommaDelimitedString(
                                    catModels.stream()
                                                    .map(model -> StringUtils.quote(model.getName()))
                                                    .collect(Collectors.toList()))
                   + "])";
        String displays = "UNNEST(ARRAY[" + StringUtils.collectionToCommaDelimitedString(
                                            catModels.stream()
                                                            .map(model -> StringUtils.quote(model.getDisplay()))
                                                            .collect(Collectors.toList()))
                               + "])";
        String descs = "UNNEST(ARRAY[" + StringUtils.collectionToCommaDelimitedString(
                                            catModels.stream()
                                                            .map(model -> StringUtils.quote(model.getDescription()))
                                                            .collect(Collectors.toList()))
                               + "])";
        String vals = StringUtils.arrayToCommaDelimitedString(
                                       new String[] { names, displays, descs });
        return "insert into facet_category (name,display,description) "
               + "VALUES (" + vals + ")"
               + " ON CONFLICT (name) DO UPDATE SET (display,description) = (EXCLUDED.display,EXCLUDED.description);";

    }

    /*Ingest facet categories from "Ideal Ingest" csv format
        Expected CSV headers:
        name(unique)	display name	description
        */

        @Transactional

        public ResponseEntity<String> updateFacetCategoriesFromCSVs(@RequestBody String input) {
            List<String[]> facetCategories;
            Map<String, Integer> headerMap;
            List<String> metaColumnNames;
            RFC4180Parser csvParser = new RFC4180Parser();
            try (CSVReader reader = new CSVReaderBuilder(new StringReader(input)).withCSVParser(csvParser).build()) {
                String[] header = reader.readNext();
                headerMap = CSVUtility.buildCsvInputsHeaderMap(header);
                String[] coreCategoryHeaders = {"name(unique)", "display name", "description"};
                metaColumnNames = CSVUtility.getExtraColumns(coreCategoryHeaders, headerMap);
                if (metaColumnNames == null) {
                    return new ResponseEntity<>(
                            "ERROR: Input headers for facet categories are not as expected. \n" +
                            "Verify that the following headers are present in the input csv file: \"name(unique)\", \"display name\", \"description\""
                            ,
                            HttpStatus.BAD_REQUEST);
                }
                facetCategories = reader.readAll();
                facetCategories.remove(header);
            } catch (IOException | CsvException e) {
                return new ResponseEntity<>(
                        "Error reading ingestion csv for facet categories. Error: \n" + Arrays.toString(e.getStackTrace()),
                        HttpStatus.BAD_REQUEST);
            }
            if (facetCategories.isEmpty()) {
                return new ResponseEntity<>(
                        "No csv records found in facet categories input file.",
                        HttpStatus.BAD_REQUEST);
            }
            int catUpdateCount = 0;
            List<FacetCategoryModel> catModels = new ArrayList<>();
            Map<String, Map<String, String>> metaMap = new HashMap<>();
            for (String[] category : facetCategories) {
                if (category.length < headerMap.size())
                    continue;
                String name = category[headerMap.get("name(unique)")];
                String display = category[headerMap.get("display name")];
                String description = category[headerMap.get("description")];

                FacetCategoryModel newCategoryModel = new FacetCategoryModel(name, display, description);
                catModels.add(newCategoryModel);
                Map<String, String> metaVals = new HashMap<>();
                for (String key : metaColumnNames) {
                    String value = category[headerMap.get(key)];
                    if (!value.isBlank()) {
                        metaVals.put(key, value);
                    }
                }
                metaMap.put(name, metaVals);
            }
            Query categoryQuery = entityManager.createNativeQuery(getUpsertCategoryBatchQuery(catModels));

            catUpdateCount += categoryQuery.executeUpdate();

            //TODO add category metadata upsert query call here
            return new ResponseEntity<>("Successfully updated " + catUpdateCount + " facet categories \n", HttpStatus.OK);
        }
}
