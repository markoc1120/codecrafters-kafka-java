package kafka.protocol;

import kafka.protocol.io.Writable;

public interface ResponseBody {
  void serialize(Writable output);

  int size();
}
