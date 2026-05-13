package com.sportingtech.bets.repository;

import com.sportingtech.bets.domain.Event;
import org.springframework.data.jpa.repository.JpaRepository;

public interface EventRepository extends JpaRepository<Event, Long> {
}
