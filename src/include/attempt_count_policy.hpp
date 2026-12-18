#pragma once

#include <atomic>
#include <azure/core/context.hpp>
#include <azure/core/http/http.hpp>
#include <azure/core/http/policies/policy.hpp>
#include <azure/core/http/raw_response.hpp>
#include <memory>

namespace duckdb {

// Counts the attempts (the first try plus SDK retries) of an operation whose Context carries a counter. Registered
// as a per-retry policy, so it runs once per attempt.
class AttemptCountPolicy : public Azure::Core::Http::Policies::HttpPolicy {
public:
	using Counter = std::shared_ptr<std::atomic<int>>;

	static const Azure::Core::Context::Key &CounterKey() {
		static const Azure::Core::Context::Key key;
		return key;
	}
	// A context whose requests count their attempts into counter
	static Azure::Core::Context CountingContext(const Counter &counter) {
		return Azure::Core::Context().WithValue(CounterKey(), counter);
	}

	std::unique_ptr<Azure::Core::Http::RawResponse> Send(Azure::Core::Http::Request &request,
	                                                     Azure::Core::Http::Policies::NextHttpPolicy next_policy,
	                                                     Azure::Core::Context const &context) const override {
		Counter counter;
		if (context.TryGetValue(CounterKey(), counter) && counter) {
			counter->fetch_add(1);
		}
		return next_policy.Send(request, context);
	}

	std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> Clone() const override {
		return std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy>(new AttemptCountPolicy());
	}
};

} // namespace duckdb
