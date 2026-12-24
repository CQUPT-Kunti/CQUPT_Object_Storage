#include <gtest/gtest.h>

#include <string>

#include "raft/common/command.h"

namespace raftdemo {
namespace {

TEST(CommandTest, BinaryPayloadRoundTrip) {
  std::string payload;
  payload.push_back('\x00');
  payload.push_back('\xff');
  payload.append("payload-with-|separators|and-utf8");

  Command cmd;
  cmd.payload = payload;

  EXPECT_TRUE(cmd.IsValid());
  EXPECT_EQ(cmd.Serialize(), payload);

  Command parsed{};
  EXPECT_TRUE(Command::Deserialize(cmd.Serialize(), &parsed));
  EXPECT_EQ(parsed.payload, payload);
}

TEST(CommandTest, EmptyPayloadIsInvalid) {
  Command cmd;
  cmd.payload.clear();

  EXPECT_FALSE(cmd.IsValid());
  EXPECT_TRUE(cmd.Serialize().empty());
}

TEST(CommandTest, DeserializeRejectsEmptyOrNull) {
  Command out{};

  EXPECT_FALSE(Command::Deserialize("", &out));
  EXPECT_FALSE(Command::Deserialize("payload", nullptr));
}

}  // namespace
}  // namespace raftdemo
