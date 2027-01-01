// The Luxir default full-text chain: unicode_word, nfkc_cf, fold, kstem.
#include "luxir/analysis/KStemmer.h"
#include "luxir/analysis/NfkcCfData.h"
#include <uni_algo/norm.h>
#include <uni_algo/ranges_conv.h>
#include <uni_algo/ranges_word.h>
#include <uni_algo/version.h>
#include <string>

static_assert(UNI_ALGO_UNICODE_VERSION == luxir::nfkc_cf_data::unicodeVersion);

extern "C" bool layer_archive_bm25_tokens(
    const char* text, size_t len, void* context,
    void (*emit)(void*, const char*, size_t)) noexcept {
  try {
    thread_local luxir::KStemmer stemmer;
    std::string normalized;
    for (auto word : una::views::word_only::utf8(std::string_view(text, len))) {
      normalized.clear();
      if (word.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789") == std::string_view::npos) {
        auto stem = stemmer.stem(word);
        emit(context, stem.data(), stem.size());
        continue;
      }
      auto decoded = una::views::utf8(word);
      for (auto it = decoded.begin(); it != decoded.end(); ++it) {
        auto mapping = luxir::nfkc_cf_data::lookup(static_cast<uint32_t>(*it)).mapping;
        if (mapping) {
          normalized.append(reinterpret_cast<const char*>(luxir::nfkc_cf_data::utf8) +
                            (mapping & 0xffffff), (mapping >> 24) & 127);
        } else {
          normalized.append(it.begin(), it.end());
        }
      }
      if (normalized.empty()) continue;
      normalized = una::norm::to_unaccent_utf8(una::norm::to_nfc_utf8(normalized));
      auto stem = stemmer.stem(normalized);
      emit(context, stem.data(), stem.size());
    }
    return true;
  } catch (...) {
    return false;
  }
}
