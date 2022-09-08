//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// catalog_test.cpp
//
// Identification: test/catalog/catalog_test.cpp
//
// Copyright (c) 2015-2019, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <string>
#include <unordered_set>
#include <vector>

#include "buffer/buffer_pool_manager.h"
#include "catalog/simple_catalog.h"
#include "gtest/gtest.h"
#include "type/value_factory.h"

namespace bustub {

// NOLINTNEXTLINE
TEST(CatalogTest, CreateTableTest) {
  auto disk_manager = new DiskManager("catalog_test.db");
  auto bpm = new BufferPoolManager(32, disk_manager);
  auto catalog = new SimpleCatalog(bpm, nullptr, nullptr);
  std::string table_name = "potato";

  // The table shouldn't exist in the catalog yet.
  EXPECT_THROW(catalog->GetTable(table_name), std::out_of_range);

  // Put the table into the catalog.
  std::vector<Column> columns;
  columns.emplace_back("A", TypeId::INTEGER);
  columns.emplace_back("B", TypeId::BOOLEAN);

  Schema schema(columns);
  auto *table_metadata = catalog->CreateTable(nullptr, table_name, schema);
  (void)table_metadata;

  std::cout << "Table name is " << table_metadata->name_ << std::endl;

  // Notice that this test case doesn't check anything! :(
  // It is up to you to extend it

  TableMetadata *tableMetaData = catalog->GetTable(table_name);
  std::cout << "Table name is " << tableMetaData->name_ << std::endl;

  TableMetadata *tableMetaDataByOid = catalog->GetTable(1);
  std::cout << "Table name is " << tableMetaDataByOid->name_ << std::endl;

  std::string table_name2 = "peach";
  EXPECT_THROW(catalog->GetTable(table_name2), std::out_of_range);

  std::vector<Column> peachColumns;
  peachColumns.emplace_back("Wt", TypeId::INTEGER);
  peachColumns.emplace_back("Type", TypeId::VARCHAR, 10);
  peachColumns.emplace_back("PluckDate", TypeId::TIMESTAMP);

  Schema peachSchema(peachColumns);
  auto *peachTableMetaData = catalog->CreateTable(nullptr, table_name2, peachSchema);
  std::cout << "Table name is " << peachTableMetaData->name_ << std::endl;

  TableMetadata *tableMetaData1 = catalog->GetTable(table_name2);
  std::cout << "Table name is " << tableMetaData1->name_ << std::endl;

  delete catalog;
  delete bpm;
  delete disk_manager;
}

}  // namespace bustub
