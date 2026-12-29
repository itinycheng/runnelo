package com.flink.platform.dao.query;

import lombok.Data;

/** common pagination and sorting query parameters. */
@Data
public abstract class BasePageQuery {

    private Integer page = 1;
    private Integer size = 20;
    private String sort;

    // Spring binds empty numeric parameters to null. Keep the pagination defaults.
    public void setPage(Integer page) {
        this.page = page == null ? 1 : page;
    }

    public void setSize(Integer size) {
        this.size = size == null ? 20 : size;
    }
}
