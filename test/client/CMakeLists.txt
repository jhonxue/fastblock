add_executable(crush_test crush_test.cc)
target_link_libraries(crush_test
    fbclient
)
target_include_directories(crush_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/include
)
add_test(NAME crush_test COMMAND crush_test)

add_executable(pgsplit_test pgsplit_test.cc)
target_link_libraries(pgsplit_test
    fbclient
)
target_include_directories(pgsplit_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/include
)
add_test(NAME pgsplit_test COMMAND pgsplit_test)