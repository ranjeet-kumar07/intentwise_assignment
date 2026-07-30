package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.http.FetchRequest;
import org.springframework.stereotype.Component;

/** Builds the {@link Paginator} a source's config asks for. */
@Component
public class PaginatorFactory {

    public Paginator create(SourceDefinition def, FetchRequest seed) {
        var spec = def.pagination();
        return switch (spec.type()) {
            case NONE -> new SinglePagePaginator(seed);
            case PAGE_NUMBER -> new PageNumberPaginator(seed, spec);
            case OFFSET_LIMIT -> new OffsetLimitPaginator(seed, spec);
            case CURSOR -> new CursorPaginator(seed, spec);
            case LINK_HEADER -> new LinkHeaderPaginator(seed, spec);
        };
    }
}
