package com.sportingtech.bets.repository;

import com.sportingtech.bets.domain.Selection;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SelectionRepository extends JpaRepository<Selection, Long> {
}
