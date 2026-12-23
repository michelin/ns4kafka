/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.michelin.ns4kafka.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.UnmanagedPrincipal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.Principal;
import com.michelin.ns4kafka.service.PrincipalService;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class PrincipalControllerTest {
    @Mock
    PrincipalService principalService;

    @InjectMocks
    PrincipalController principalController;

    @Test
    void shouldListUnmanagedPrincipals() throws Exception {
        Optional<String> cluster = Optional.of("local");
        List<UnmanagedPrincipal> unmanagedPrincipals = List.of(UnmanagedPrincipal.builder()
                .cluster("local")
                .principals(List.of(new Principal("User:sa-unknown", List.of(), List.of())))
                .build());
        when(principalService.listUnmanagedPrincipals(cluster)).thenReturn(unmanagedPrincipals);

        assertEquals(unmanagedPrincipals, principalController.listUnmanagedPrincipals(cluster));
    }
}
