//
// detail/xsdk_fd_set_adapter.hpp
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
//
// Xbox 360 (xsdk) port: the select reactor's descriptor sets kept as a list
// and waited on with poll, since xsdk's select only takes descriptors under
// FD_SETSIZE (64) and sockets are numbered up to 266.
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#ifndef BOOST_ASIO_DETAIL_XSDK_FD_SET_ADAPTER_HPP
#define BOOST_ASIO_DETAIL_XSDK_FD_SET_ADAPTER_HPP

#include <boost/asio/detail/config.hpp>

#if defined(BOOST_ASIO_XSDK)

#include <algorithm>
#include <vector>
#include <boost/asio/detail/noncopyable.hpp>
#include <boost/asio/detail/reactor_op_queue.hpp>
#include <boost/asio/detail/socket_types.hpp>

#include <boost/asio/detail/push_options.hpp>

namespace boost {
namespace asio {
namespace detail {

// One of the reactor's three sets (read, write, except): the descriptors
// asked for, and after a wait, those found ready. The reactor's wait passes
// all three to socket_ops::select, which on xsdk builds one pollfd array.
class xsdk_fd_set_adapter : noncopyable
{
public:
  xsdk_fd_set_adapter()
    : max_descriptor_(invalid_socket)
  {
  }

  void reset()
  {
    wanted_.clear();
    ready_.clear();
    max_descriptor_ = invalid_socket;
  }

  bool set(socket_type descriptor)
  {
    if (std::find(wanted_.begin(), wanted_.end(), descriptor)
        == wanted_.end())
      wanted_.push_back(descriptor);
    if (max_descriptor_ == invalid_socket || descriptor > max_descriptor_)
      max_descriptor_ = descriptor;
    return true;
  }

  void set(reactor_op_queue<socket_type>& operations, op_queue<operation>&)
  {
    reactor_op_queue<socket_type>::iterator i = operations.begin();
    while (i != operations.end())
    {
      reactor_op_queue<socket_type>::iterator op_iter = i++;
      set(op_iter->first);
    }
  }

  bool is_set(socket_type descriptor) const
  {
    return std::find(ready_.begin(), ready_.end(), descriptor)
      != ready_.end();
  }

  // What socket_ops::select takes in place of an fd_set on xsdk.
  operator xsdk_fd_set_adapter*()
  {
    return this;
  }

  socket_type max_descriptor() const
  {
    return max_descriptor_;
  }

  void perform(reactor_op_queue<socket_type>& operations,
      op_queue<operation>& ops) const
  {
    for (std::size_t i = 0; i < ready_.size(); ++i)
      operations.perform_operations(ready_[i], ops);
  }

  const std::vector<socket_type>& wanted() const { return wanted_; }
  void mark_ready(socket_type descriptor) { ready_.push_back(descriptor); }
  void clear_ready() { ready_.clear(); }

private:
  std::vector<socket_type> wanted_;
  std::vector<socket_type> ready_;
  socket_type max_descriptor_;
};

} // namespace detail
} // namespace asio
} // namespace boost

#include <boost/asio/detail/pop_options.hpp>

#endif // defined(BOOST_ASIO_XSDK)

#endif // BOOST_ASIO_DETAIL_XSDK_FD_SET_ADAPTER_HPP
