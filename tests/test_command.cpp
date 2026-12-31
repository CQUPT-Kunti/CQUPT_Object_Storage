#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "raft/common/command.h"

namespace raftdemo {
namespace {

TEST(CommandTest, BinaryPayloadRoundTrip) {
  std::vector<std::uint8_t> payload;
  payload.push_back(0x00);
  payload.push_back(0xff);
  const std::string tail = "payload-with-|separators|and-utf8";
  payload.insert(payload.end(), tail.begin(), tail.end());

  Command cmd;
  cmd.payload = payload;

  EXPECT_TRUE(cmd.IsValid());
  EXPECT_EQ(cmd.Serialize(), payload);

  Command parsed{};
  EXPECT_TRUE(Command::Deserialize(cmd.Serialize(), &parsed));
  EXPECT_EQ(parsed.payload, payload);
}

TEST(CommandTest, EmptyPayloadIsValid) {
  Command cmd;
  cmd.payload.clear();

  EXPECT_TRUE(cmd.IsValid());
  EXPECT_TRUE(cmd.Serialize().empty());

  Command parsed{};
  EXPECT_TRUE(Command::Deserialize({}, &parsed));
  EXPECT_TRUE(parsed.payload.empty());
}

TEST(CommandTest, DeserializeRejectsNullOutput) {
  const std::vector<std::uint8_t> payload{'p', 'a', 'y', 'l', 'o', 'a', 'd'};
  Command out{};
  EXPECT_TRUE(Command::Deserialize(payload, &out));
  EXPECT_EQ(out.payload, payload);
  EXPECT_FALSE(Command::Deserialize(payload, nullptr));
}

}  // namespace
}  // namespace raftdemo
