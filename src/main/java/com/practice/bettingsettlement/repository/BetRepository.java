package com.practice.bettingsettlement.repository;

import com.practice.bettingsettlement.domain.Bet;
import com.practice.bettingsettlement.domain.BetStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface BetRepository extends JpaRepository<Bet, Long> {

    List<Bet> findByEventIdAndStatus(String eventId, BetStatus status);

    List<Bet> findByUserId(Long userId);
}
