if(USE_UB)
  file(GLOB TENT_UB_SOURCES CONFIGURE_DEPENDS "*.cpp")
  add_library(tent_xport_ub STATIC ${TENT_UB_SOURCES})
  target_link_libraries(tent_xport_ub PUBLIC tent_common Urma::urma)
  if(URMA_LIBRARY)
    target_compile_definitions(tent_xport_ub PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  # D-22: BONDP bonding control is opt-in so physical-only builds compile and
  # link against the standard URMA headers/library alone. Without it, opening
  # a bonding device fails closed (NotImplemented) in RealUrmaAdapter.
  option(TENT_UB_BONDP
         "Enable BONDP bonding control (requires urma_ubagg.h and liburma)" OFF)
  if(TENT_UB_BONDP)
    if(NOT URMA_LIBRARY)
      message(FATAL_ERROR "TENT_UB_BONDP=ON requires URMA_LIBRARY (liburma)")
    endif()
    find_path(TENT_UB_BONDP_INCLUDE_DIR NAMES urma_ubagg.h
              HINTS "${URMA_INCLUDE_DIR}/../bond/include" /usr/include
                    /usr/local/include)
    if(NOT TENT_UB_BONDP_INCLUDE_DIR)
      message(FATAL_ERROR "TENT_UB_BONDP=ON but urma_ubagg.h was not found")
    endif()
    target_include_directories(tent_xport_ub
                               PRIVATE ${TENT_UB_BONDP_INCLUDE_DIR})
    # PUBLIC so ub::kBuildHasBondp is correct in the library and in the tests
    # that link it. Only urma_adapter.cpp includes urma_ubagg.h, and it does so
    # under TENT_HAS_REAL_URMA, so the header stays PRIVATE.
    target_compile_definitions(tent_xport_ub PUBLIC TENT_UB_HAS_BONDP=1)
  endif()
  # TENT_HAS_REAL_URMA is only defined when the real liburma is found, so the
  # RealUrmaAdapter class is normally never parsed and a broken edit can hide
  # behind the stub. Parsing it needs headers only, and the fetched UMDK tree
  # always provides those: keep an on-demand target that compiles the real
  # provider code without linking it. EXCLUDE_FROM_ALL keeps the default build
  # unchanged; CI builds this target by name.
  if(URMA_INCLUDE_DIR)
    add_library(tent_ub_real_urma_syntax OBJECT EXCLUDE_FROM_ALL
                "${CMAKE_CURRENT_SOURCE_DIR}/urma_adapter.cpp")
    target_link_libraries(tent_ub_real_urma_syntax PRIVATE tent_common
                                                          Urma::urma)
    target_compile_definitions(tent_ub_real_urma_syntax
                               PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  # Test-only loopback adapter. Its source lives under tests/ and is linked in
  # only when USE_UB_MOCK=ON, so normal builds are unchanged.
  if(USE_UB_MOCK)
    set(TENT_UB_MOCK_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/ub_mock)
    target_sources(tent_xport_ub
                   PRIVATE ${TENT_UB_MOCK_DIR}/loopback_urma_adapter.cpp)
    target_include_directories(tent_xport_ub PUBLIC ${TENT_UB_MOCK_DIR})
    target_compile_definitions(tent_xport_ub PRIVATE TENT_UB_MOCK_ADAPTER=1)
    message(WARNING "USE_UB_MOCK is ON: TENT UB includes a test-only "
                    "loopback adapter (MC_TENT_UB_MOCK=1 enables it)")
  endif()
endif()
