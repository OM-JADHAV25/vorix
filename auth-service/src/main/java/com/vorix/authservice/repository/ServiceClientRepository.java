package com.vorix.authservice.repository;

import com.vorix.authservice.entity.ServiceClient;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ServiceClientRepository extends JpaRepository<ServiceClient, String> {
}
